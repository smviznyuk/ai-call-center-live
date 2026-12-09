import pg from 'pg';
import { createHash } from 'node:crypto';

const { Pool } = pg;

const DATABASE_URL = process.env.DATABASE_URL;

if (!DATABASE_URL) {
  throw new Error('Missing DATABASE_URL.');
}

const isLocalDatabase = /localhost|127\.0\.0\.1/i.test(DATABASE_URL);

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: isLocalDatabase ? false : { rejectUnauthorized: false },
});

function cleanText(value) {
  if (typeof value !== 'string') return null;
  const cleaned = value.trim();
  return cleaned || null;
}

function normalizePhoneForStorage(value) {
  const raw = cleanText(value);
  if (!raw) return null;

  if (raw.startsWith('+')) {
    const digits = raw.replace(/\D/g, '');
    return digits ? `+${digits}` : null;
  }

  const digits = raw.replace(/\D/g, '');
  if (digits.length === 10) return `+1${digits}`;
  if (digits.length === 11 && digits.startsWith('1')) return `+${digits}`;
  return null;
}

// The advisory lock serializes Thumbtack lead/message writes and recovery.
// Ordinary telephone CRM operations do not need to take this lock.
async function lockThumbtack(client) {
  await client.query('SELECT pg_advisory_xact_lock(827491, 4021)');
}

async function migrateJobStatusConstraint(client) {
  const allowed = "status IN ('new', 'waiting_for_customer', 'waiting_for_approval', 'scheduled', 'open', 'requested', 'waiting_approval', 'confirmed', 'reschedule_requested', 'technician_en_route', 'in_progress', 'completed', 'cancelled')";
  const marker = 'ai-call-center:status-v2';
  const { rows } = await client.query(`
    SELECT c.contype, pg_get_expr(c.conbin, c.conrelid) AS expression,
           c.conkey = ARRAY[a.attnum] AS status_only,
           obj_description(c.oid, 'pg_constraint') AS marker
    FROM pg_constraint c
    JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attname = 'status'
    WHERE c.conrelid = 'jobs'::regclass AND c.conname = 'jobs_status_check'
  `);
  const old = rows[0];
  if (old?.marker === marker) return;
  if (old && (old.contype !== 'c' || !old.status_only || !old.expression)) {
    throw new Error('Unexpected jobs_status_check definition; manual review required.');
  }
  // The existing expression is retrieved from PostgreSQL, not from a webhook.
  const expression = old ? `((${old.expression}) OR (${allowed}))` : `(${allowed})`;
  if (old) await client.query('ALTER TABLE jobs DROP CONSTRAINT jobs_status_check');
  await client.query(`ALTER TABLE jobs ADD CONSTRAINT jobs_status_check CHECK (${expression})`);
  await client.query("COMMENT ON CONSTRAINT jobs_status_check ON jobs IS 'ai-call-center:status-v2'");
  console.log('Database migration: jobs_status_check expanded');
}

// Store a durable raw receipt before a Job transaction can fail. The receipt
// key is a content hash; the webhook route can additionally store its event ID.
async function preserveThumbtackReceipt(kind, negotiationId, messageId, rawPayload) {
  const payload = rawPayload ?? {};
  const hash = createHash('sha256').update(JSON.stringify(payload)).digest('hex');
  await saveThumbtackWebhookEvent({
    eventKey: `receipt:${kind}:${negotiationId}:${messageId || ''}:${hash}`,
    eventType: kind === 'lead' ? 'NegotiationEvent' : 'MessageEvent',
    negotiationId, messageId, rawPayload: payload,
  });
}

async function ensureThumbtackPlaceholder(client, negotiationId) {
  const found = await client.query(
    'SELECT * FROM jobs WHERE thumbtack_negotiation_id = $1 FOR UPDATE', [negotiationId]
  );
  if (found.rows[0]) return { job: found.rows[0], created: false };
  // A legacy schema requires customer_id NOT NULL. Never attach an unknown
  // caller to a real customer just because a message contains a name.
  const customer = (await client.query('INSERT INTO customers DEFAULT VALUES RETURNING *')).rows[0];
  const job = (await client.query(`
    INSERT INTO jobs (customer_id, source, status, service_fee_cents,
                      thumbtack_negotiation_id, thumbtack_placeholder)
    VALUES ($1, 'thumbtack', 'requested', NULL, $2, TRUE) RETURNING *
  `, [customer.id, negotiationId])).rows[0];
  await client.query(`
    INSERT INTO job_events (job_number, event_type, details)
    VALUES ($1, 'thumbtack_placeholder_created', $2::jsonb)
  `, [job.job_number, JSON.stringify({ negotiationId, reason: 'lead_details_missing' })]);
  return { job, created: true };
}

async function linkThumbtackMessages(client, jobNumber, negotiationId) {
  const linked = await client.query(`
    UPDATE thumbtack_messages SET job_number = $1
    WHERE negotiation_id = $2 AND job_number IS NULL
  `, [jobNumber, negotiationId]);
  // Replay-safe even when a webhook is delivered repeatedly. Existing events
  // are not deleted, and their data is not rewritten.
  await client.query(`
    INSERT INTO job_events (job_number, event_type, details)
    SELECT m.job_number, 'thumbtack_message_received',
           jsonb_build_object('messageId', m.message_id, 'negotiationId', m.negotiation_id,
                              'sender', m.sender, 'text', m.text, 'sentAt', m.sent_at)
    FROM thumbtack_messages m
    WHERE m.negotiation_id = $2 AND m.job_number = $1
      AND NOT EXISTS (SELECT 1 FROM job_events e WHERE e.job_number = m.job_number
                      AND e.event_type = 'thumbtack_message_received'
                      AND e.details->>'messageId' = m.message_id)
  `, [jobNumber, negotiationId]);
  return linked.rowCount;
}

async function recoverThumbtackLinks(client) {
  // Reconstruct only a placeholder when no verified lead details remain.
  // Existing job_number associations and customer records are preserved.
  const { rows } = await client.query(`
    SELECT DISTINCT negotiation_id FROM (
      SELECT negotiation_id FROM thumbtack_messages WHERE job_number IS NULL
      UNION ALL
      SELECT negotiation_id FROM thumbtack_leads WHERE job_number IS NULL
      UNION ALL
      SELECT e.negotiation_id FROM thumbtack_webhook_events e
      WHERE e.event_type ILIKE 'Negotiation%' AND e.negotiation_id IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.thumbtack_negotiation_id = e.negotiation_id)
    ) pending WHERE negotiation_id IS NOT NULL AND negotiation_id <> ''
    ORDER BY negotiation_id
  `);
  let created = 0;
  let linked = 0;
  for (const { negotiation_id: id } of rows) {
    const entry = await ensureThumbtackPlaceholder(client, id);
    if (entry.created) created++;
    linked += await linkThumbtackMessages(client, entry.job.job_number, id);
    await client.query(`
      UPDATE thumbtack_leads SET job_number = $1,
        customer_id = COALESCE(customer_id, $2), updated_at = NOW()
      WHERE negotiation_id = $3 AND job_number IS NULL
    `, [entry.job.job_number, entry.job.customer_id, id]);
  }
  return { created, linked };
}

export async function initDatabase() {
  const client = await pool.connect();

  try {
    await client.query('BEGIN');
    await lockThumbtack(client);

    await client.query(`
      CREATE TABLE IF NOT EXISTS customers (
        id BIGSERIAL PRIMARY KEY,
        phone_e164 TEXT UNIQUE,
        name TEXT,
        email TEXT,
        default_address TEXT,
        default_zip TEXT,
        preferred_language TEXT,
        thumbtack_customer_id TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await client.query(`
      ALTER TABLE customers
        ADD COLUMN IF NOT EXISTS thumbtack_customer_id TEXT
    `);

    // Thumbtack can send a useful lead without exposing a phone number.
    // Keep phone nullable so those leads can still have a Customer record.
    await client.query(`
      ALTER TABLE customers
        ALTER COLUMN phone_e164 DROP NOT NULL
    `);

    await client.query(`
      CREATE UNIQUE INDEX IF NOT EXISTS customers_thumbtack_customer_id_uidx
      ON customers (thumbtack_customer_id)
      WHERE thumbtack_customer_id IS NOT NULL
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS jobs (
        job_number BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1001) PRIMARY KEY,
        customer_id BIGINT REFERENCES customers(id) ON DELETE SET NULL,
        source TEXT NOT NULL DEFAULT 'phone',
        category TEXT,
        problem_summary TEXT,
        equipment_type TEXT,
        urgency TEXT,
        status TEXT NOT NULL DEFAULT 'open',
        service_address TEXT,
        service_zip TEXT,
        requested_start TIMESTAMPTZ,
        requested_time_text TEXT,
        requested_time_minutes INTEGER,
        confirmed_start TIMESTAMPTZ,
        service_fee_cents INTEGER DEFAULT NULL,
        callback_at_caller_number BOOLEAN,
        callback_phone TEXT,
        diagnosis TEXT,
        work_performed TEXT,
        total_cents INTEGER,
        amount_paid_cents INTEGER,
        payment_status TEXT,
        twilio_call_sid TEXT,
        thumbtack_negotiation_id TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    const jobColumns = [
      ['requested_time_text', 'TEXT'],
      ['requested_time_minutes', 'INTEGER'],
      ['requested_date_local', 'DATE'],
      ['requested_window_start_minutes', 'INTEGER'],
      ['requested_window_end_minutes', 'INTEGER'],
      ['callback_at_caller_number', 'BOOLEAN'],
      ['callback_phone', 'TEXT'],
      ['thumbtack_negotiation_id', 'TEXT'],
      ['thumbtack_placeholder', 'BOOLEAN NOT NULL DEFAULT FALSE'],
    ];

    for (const [column, type] of jobColumns) {
      await client.query(
        `ALTER TABLE jobs ADD COLUMN IF NOT EXISTS ${column} ${type}`
      );
    }

    // Unknown or mixed visit times must not retain an old fee.
    // Existing rows are untouched, including historical quoted/paid fees.
    await client.query(`ALTER TABLE jobs ALTER COLUMN service_fee_cents DROP NOT NULL, ALTER COLUMN service_fee_cents DROP DEFAULT`);
    console.log('Database migration: nullable service fee and visit window columns ready');

    // Expand the legacy status CHECK without losing its previously allowed values.
    // The old and new expressions are combined, and the migration is atomic.
    await migrateJobStatusConstraint(client);

    await client.query(`
      CREATE UNIQUE INDEX IF NOT EXISTS jobs_twilio_call_sid_uidx
      ON jobs (twilio_call_sid)
      WHERE twilio_call_sid IS NOT NULL
    `);

    await client.query(`
      CREATE UNIQUE INDEX IF NOT EXISTS jobs_thumbtack_negotiation_id_uidx
      ON jobs (thumbtack_negotiation_id)
      WHERE thumbtack_negotiation_id IS NOT NULL
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS appointments (
        id BIGSERIAL PRIMARY KEY,
        job_number BIGINT NOT NULL REFERENCES jobs(job_number) ON DELETE CASCADE,
        requested_start TIMESTAMPTZ,
        confirmed_start TIMESTAMPTZ,
        status TEXT NOT NULL DEFAULT 'requested',
        notes TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS payments (
        id BIGSERIAL PRIMARY KEY,
        job_number BIGINT NOT NULL REFERENCES jobs(job_number) ON DELETE CASCADE,
        amount_cents INTEGER NOT NULL,
        method TEXT,
        status TEXT,
        reference TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS job_events (
        id BIGSERIAL PRIMARY KEY,
        job_number BIGINT NOT NULL REFERENCES jobs(job_number) ON DELETE CASCADE,
        event_type TEXT NOT NULL,
        details JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS job_events_job_number_created_idx
      ON job_events (job_number, created_at)
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS transcript_chunks (
        id BIGSERIAL PRIMARY KEY,
        job_number BIGINT NOT NULL REFERENCES jobs(job_number) ON DELETE CASCADE,
        speaker TEXT NOT NULL,
        text TEXT NOT NULL,
        start_ms BIGINT,
        end_ms BIGINT,
        event_id TEXT,
        openai_session_id TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    // Existing databases may predate these transcript metadata columns.
    // CREATE TABLE IF NOT EXISTS does not upgrade existing tables.
    // Keep the columns nullable so historical rows are preserved.
    await client.query(`
      ALTER TABLE transcript_chunks
        ADD COLUMN IF NOT EXISTS start_ms BIGINT,
        ADD COLUMN IF NOT EXISTS end_ms BIGINT,
        ADD COLUMN IF NOT EXISTS event_id TEXT,
        ADD COLUMN IF NOT EXISTS openai_session_id TEXT
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS transcript_chunks_job_number_id_idx
      ON transcript_chunks (job_number, id)
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS transcript_turns (
        id BIGSERIAL PRIMARY KEY,
        job_number BIGINT NOT NULL REFERENCES jobs(job_number) ON DELETE CASCADE,
        speaker TEXT NOT NULL,
        text TEXT NOT NULL,
        openai_session_id TEXT,
        turn_key TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await client.query(`
      CREATE UNIQUE INDEX IF NOT EXISTS transcript_turns_job_turn_key_uidx
      ON transcript_turns (job_number, turn_key)
      WHERE turn_key IS NOT NULL
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS transcript_turns_job_number_id_idx
      ON transcript_turns (job_number, id)
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS call_transcripts (
        job_number BIGINT PRIMARY KEY REFERENCES jobs(job_number) ON DELETE CASCADE,
        readable_text TEXT NOT NULL DEFAULT '',
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        finalized_at TIMESTAMPTZ
      )
    `);

    // Raw webhook audit trail. It is intentionally separate from Jobs so we
    // can inspect Thumbtack payloads without losing fields we do not map yet.
    await client.query(`
      CREATE TABLE IF NOT EXISTS thumbtack_webhook_events (
        event_key TEXT PRIMARY KEY,
        event_type TEXT,
        negotiation_id TEXT,
        message_id TEXT,
        raw_payload JSONB NOT NULL,
        received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS thumbtack_webhook_events_negotiation_idx
      ON thumbtack_webhook_events (negotiation_id, received_at)
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS thumbtack_leads (
        negotiation_id TEXT PRIMARY KEY,
        job_number BIGINT REFERENCES jobs(job_number) ON DELETE SET NULL,
        customer_id BIGINT REFERENCES customers(id) ON DELETE SET NULL,
        thumbtack_customer_id TEXT,
        business_id TEXT,
        thumbtack_status TEXT,
        category_name TEXT,
        customer_display_name TEXT,
        phone_e164 TEXT,
        city TEXT,
        state TEXT,
        zip_code TEXT,
        requested_time_text TEXT,
        lead_price JSONB,
        raw_payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS thumbtack_leads_job_number_idx
      ON thumbtack_leads (job_number)
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS thumbtack_messages (
        message_id TEXT PRIMARY KEY,
        negotiation_id TEXT NOT NULL,
        job_number BIGINT REFERENCES jobs(job_number) ON DELETE SET NULL,
        sender TEXT,
        text TEXT,
        sent_at TIMESTAMPTZ,
        raw_payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS thumbtack_messages_negotiation_sent_idx
      ON thumbtack_messages (negotiation_id, sent_at, created_at)
    `);

    const recovered = await recoverThumbtackLinks(client);

    await client.query('COMMIT');
    console.log('Database migration: transcript_chunks metadata columns ready');
    console.log('Database initialized');
    console.log(`Thumbtack recovery: ${recovered.created} placeholder Jobs, ${recovered.linked} messages linked`);
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export async function findOrCreateCustomer(phoneE164) {
  const normalizedPhone = normalizePhoneForStorage(phoneE164) || cleanText(phoneE164);

  if (!normalizedPhone) {
    throw new Error('findOrCreateCustomer requires a phone number.');
  }

  const existing = await pool.query(
    `SELECT * FROM customers WHERE phone_e164 = $1 LIMIT 1`,
    [normalizedPhone]
  );

  if (existing.rows[0]) return existing.rows[0];

  const inserted = await pool.query(
    `
      INSERT INTO customers (phone_e164)
      VALUES ($1)
      ON CONFLICT (phone_e164)
      DO UPDATE SET updated_at = NOW()
      RETURNING *
    `,
    [normalizedPhone]
  );

  return inserted.rows[0];
}

export async function createJobForCall({ customerId, callSid }) {
  const result = await pool.query(
    `
      INSERT INTO jobs (
        customer_id,
        source,
        status,
        service_fee_cents,
        twilio_call_sid
      )
      VALUES ($1, 'phone', 'open', NULL, $2)
      ON CONFLICT (twilio_call_sid)
      WHERE twilio_call_sid IS NOT NULL
      DO UPDATE SET
        customer_id = COALESCE(jobs.customer_id, EXCLUDED.customer_id),
        updated_at = NOW()
      RETURNING *
    `,
    [customerId || null, callSid || null]
  );

  return result.rows[0];
}

export async function updateJobServiceFee({
  jobNumber, serviceFeeCents, requestedTimeText = null, requestedTimeMinutes = null,
  requestedDateLocal = null, requestedWindowStartMinutes = null, requestedWindowEndMinutes = null,
}) {
  const validMinute = n => Number.isInteger(n) && n >= 0 && n <= 1439 ? n : null;
  if (serviceFeeCents !== null && ![9500, 15000].includes(serviceFeeCents)) {
    throw new Error('Invalid service-call fee');
  }
  // Replace the scheduling state atomically. NULL explicitly clears a stale value.
  const result = await pool.query(`
    UPDATE jobs SET service_fee_cents = $2, requested_time_text = $3,
      requested_time_minutes = $4, requested_date_local = $5::date,
      requested_window_start_minutes = $6, requested_window_end_minutes = $7,
      updated_at = NOW() WHERE job_number = $1 RETURNING *
  `, [jobNumber, serviceFeeCents, cleanText(requestedTimeText), validMinute(requestedTimeMinutes),
    requestedDateLocal, validMinute(requestedWindowStartMinutes), validMinute(requestedWindowEndMinutes)]);
  return result.rows[0] || null;
}

export async function updateCrmFromConversation({
  jobNumber,
  customerId,
  customerName,
  preferredLanguage,
  category,
  problemSummary,
  equipmentType,
  urgency,
  serviceAddress,
  serviceZip,
  requestedTimeText,
  callbackAtCallerNumber,
  callbackPhone,
}) {
  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    const customerSets = [];
    const customerValues = [customerId];

    const addCustomer = (column, value) => {
      if (value === undefined || value === null || value === '') return;
      customerValues.push(value);
      customerSets.push(`${column} = $${customerValues.length}`);
    };

    addCustomer('name', cleanText(customerName));
    addCustomer('preferred_language', cleanText(preferredLanguage));
    addCustomer('default_address', cleanText(serviceAddress));
    addCustomer('default_zip', cleanText(serviceZip));

    if (customerId && customerSets.length) {
      customerSets.push('updated_at = NOW()');
      await client.query(
        `UPDATE customers SET ${customerSets.join(', ')} WHERE id = $1`,
        customerValues
      );
    }

    const jobSets = [];
    const jobValues = [jobNumber];

    const addJob = (column, value) => {
      if (value === undefined || value === null || value === '') return;
      jobValues.push(value);
      jobSets.push(`${column} = $${jobValues.length}`);
    };

    addJob('category', cleanText(category));
    addJob('problem_summary', cleanText(problemSummary));
    addJob('equipment_type', cleanText(equipmentType));
    addJob('urgency', cleanText(urgency));
    addJob('service_address', cleanText(serviceAddress));
    addJob('service_zip', cleanText(serviceZip));
    addJob('requested_time_text', cleanText(requestedTimeText));

    if (callbackAtCallerNumber === true || callbackAtCallerNumber === false) {
      addJob('callback_at_caller_number', callbackAtCallerNumber);
    }

    addJob('callback_phone', normalizePhoneForStorage(callbackPhone) || cleanText(callbackPhone));

    if (jobSets.length) {
      jobSets.push('updated_at = NOW()');
      await client.query(
        `UPDATE jobs SET ${jobSets.join(', ')} WHERE job_number = $1`,
        jobValues
      );
    }

    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export async function recordJobEvent(jobNumber, eventType, details = {}) {
  const result = await pool.query(
    `
      INSERT INTO job_events (job_number, event_type, details)
      VALUES ($1, $2, $3::jsonb)
      RETURNING *
    `,
    [jobNumber, eventType, JSON.stringify(details || {})]
  );

  return result.rows[0];
}

export async function saveTranscriptChunks(jobNumber, chunks = []) {
  if (!chunks.length) return;

  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    for (const chunk of chunks) {
      const text = cleanText(chunk.text);
      if (!text) continue;

      await client.query(
        `
          INSERT INTO transcript_chunks (
            job_number,
            speaker,
            text,
            start_ms,
            end_ms,
            event_id,
            openai_session_id
          )
          VALUES ($1, $2, $3, $4, $5, $6, $7)
        `,
        [
          jobNumber,
          chunk.speaker || 'unknown',
          text,
          chunk.startMs ?? null,
          chunk.endMs ?? null,
          chunk.eventId ?? null,
          chunk.sessionId ?? null,
        ]
      );
    }

    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export async function saveReadableTranscriptTurn({
  jobNumber,
  speaker,
  text,
  sessionId = null,
  turnKey = null,
}) {
  const cleanedText = cleanText(text);
  if (!cleanedText) return null;

  const result = await pool.query(
    `
      INSERT INTO transcript_turns (
        job_number,
        speaker,
        text,
        openai_session_id,
        turn_key
      )
      VALUES ($1, $2, $3, $4, $5)
      ON CONFLICT (job_number, turn_key)
      WHERE turn_key IS NOT NULL
      DO NOTHING
      RETURNING *
    `,
    [jobNumber, speaker, cleanedText, sessionId, turnKey]
  );

  await rebuildReadableTranscript(jobNumber);
  return result.rows[0] || null;
}

export async function rebuildReadableTranscript(jobNumber) {
  const turns = await pool.query(
    `
      SELECT speaker, text
      FROM transcript_turns
      WHERE job_number = $1
      ORDER BY id ASC
    `,
    [jobNumber]
  );

  const readableText = turns.rows
    .map((row) => {
      const label = row.speaker === 'assistant' ? 'Mia' : 'Customer';
      return `${label}: ${row.text}`;
    })
    .join('\n\n');

  const result = await pool.query(
    `
      INSERT INTO call_transcripts (job_number, readable_text, updated_at)
      VALUES ($1, $2, NOW())
      ON CONFLICT (job_number)
      DO UPDATE SET
        readable_text = EXCLUDED.readable_text,
        updated_at = NOW()
      RETURNING *
    `,
    [jobNumber, readableText]
  );

  return result.rows[0];
}

export async function finalizeReadableTranscript(jobNumber) {
  await rebuildReadableTranscript(jobNumber);

  const result = await pool.query(
    `
      UPDATE call_transcripts
      SET finalized_at = NOW(), updated_at = NOW()
      WHERE job_number = $1
      RETURNING *
    `,
    [jobNumber]
  );

  return result.rows[0] || null;
}

async function findOrCreateThumbtackCustomer(client, {
  thumbtackCustomerId, phoneE164, name, serviceAddress, serviceZip,
  existingCustomerId = null, placeholder = false,
}) {
  const externalId = cleanText(thumbtackCustomerId);
  const normalizedPhone = normalizePhoneForStorage(phoneE164);
  let phone = normalizedPhone;
  const byId = externalId ? (await client.query(
    'SELECT * FROM customers WHERE thumbtack_customer_id = $1 FOR UPDATE', [externalId]
  )).rows[0] : null;
  const byPhone = phone ? (await client.query(
    'SELECT * FROM customers WHERE phone_e164 = $1 FOR UPDATE', [phone]
  )).rows[0] : null;
  const prior = existingCustomerId ? (await client.query(
    'SELECT * FROM customers WHERE id = $1 FOR UPDATE', [existingCustomerId]
  )).rows[0] : null;
  let existing = byId || null;
  if (!existing && byPhone && (!externalId || !byPhone.thumbtack_customer_id || byPhone.thumbtack_customer_id === externalId)) {
    existing = byPhone;
  }
  if (!existing && prior && (!externalId || !prior.thumbtack_customer_id || prior.thumbtack_customer_id === externalId)
      && (!phone || !prior.phone_e164 || prior.phone_e164 === phone)) {
    existing = prior;
  }
  // A reused phone with a different external identity is not evidence of
  // identity. Preserve the raw phone on the lead, but do not merge customers.
  if (byPhone && (!existing || byPhone.id !== existing.id)) phone = null;
  if (prior && !placeholder && existing && prior.id !== existing.id) {
    // Do not silently reassign a real existing Job to a different customer.
    console.warn('Thumbtack customer identity conflict: existing Job customer preserved');
    return prior;
  }
  if (existing) {
    return (await client.query(`
      UPDATE customers SET
        thumbtack_customer_id = COALESCE(thumbtack_customer_id, $2),
        phone_e164 = COALESCE(phone_e164, $3),
        name = COALESCE(name, $4),
        default_address = COALESCE(default_address, $5),
        default_zip = COALESCE(default_zip, $6), updated_at = NOW()
      WHERE id = $1 RETURNING *
    `, [existing.id, externalId, phone, cleanText(name), cleanText(serviceAddress), cleanText(serviceZip)])).rows[0];
  }
  if (prior && !placeholder) {
    console.warn('Thumbtack customer identity conflict: existing Job customer preserved');
    return prior;
  }
  return (await client.query(`
    INSERT INTO customers (phone_e164, name, default_address, default_zip, thumbtack_customer_id)
    VALUES ($1, $2, $3, $4, $5) RETURNING *
  `, [phone, cleanText(name), cleanText(serviceAddress), cleanText(serviceZip), externalId])).rows[0];
}

export async function upsertThumbtackLead({
  negotiationId,
  businessId = null,
  thumbtackStatus = null,
  categoryName = null,
  thumbtackCustomerId = null,
  customerDisplayName = null,
  phoneE164 = null,
  city = null,
  state = null,
  zipCode = null,
  serviceAddress = null,
  problemSummary = null,
  requestedTimeText = null,
  leadPrice = null,
  rawPayload,
}) {
  if (!cleanText(negotiationId)) {
    throw new Error('Thumbtack lead is missing negotiationID.');
  }

  negotiationId = cleanText(negotiationId);
  await preserveThumbtackReceipt('lead', negotiationId, null, rawPayload);
  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    await lockThumbtack(client);
    const existingJob = await client.query(
      `SELECT * FROM jobs WHERE thumbtack_negotiation_id = $1 FOR UPDATE`, [negotiationId]
    );
    const previous = existingJob.rows[0];
    const customer = await findOrCreateThumbtackCustomer(client, {
      thumbtackCustomerId, phoneE164, name: customerDisplayName,
      serviceAddress, serviceZip: zipCode,
      existingCustomerId: previous?.customer_id,
      placeholder: previous?.thumbtack_placeholder === true,
    });

    let job;

    if (existingJob.rows[0]) {
      const updated = await client.query(
        `
          UPDATE jobs
          SET
            customer_id = CASE WHEN thumbtack_placeholder THEN $2 ELSE COALESCE(customer_id, $2) END,
            thumbtack_placeholder = FALSE,
            source = 'thumbtack',
            category = COALESCE(category, $3),
            problem_summary = COALESCE(problem_summary, $4),
            service_address = COALESCE(service_address, $5),
            service_zip = COALESCE(service_zip, $6),
            requested_time_text = COALESCE(requested_time_text, $7),
            updated_at = NOW()
          WHERE thumbtack_negotiation_id = $1
          RETURNING *
        `,
        [
          negotiationId,
          customer.id,
          cleanText(categoryName),
          cleanText(problemSummary),
          cleanText(serviceAddress),
          cleanText(zipCode),
          cleanText(requestedTimeText),
        ]
      );
      job = updated.rows[0];
    } else {
      const inserted = await client.query(
        `
          INSERT INTO jobs (
            customer_id,
            source,
            category,
            problem_summary,
            status,
            service_address,
            service_zip,
            requested_time_text,
            service_fee_cents,
            thumbtack_negotiation_id
          )
          VALUES ($1, 'thumbtack', $2, $3, 'requested', $4, $5, $6, NULL, $7)
          RETURNING *
        `,
        [
          customer.id,
          cleanText(categoryName),
          cleanText(problemSummary),
          cleanText(serviceAddress),
          cleanText(zipCode),
          cleanText(requestedTimeText),
          negotiationId,
        ]
      );
      job = inserted.rows[0];
    }

    if (!previous || previous.thumbtack_placeholder) {
      await client.query(
        `
          INSERT INTO job_events (job_number, event_type, details)
          VALUES ($1, 'thumbtack_lead_created', $2::jsonb)
        `,
        [
          job.job_number,
          JSON.stringify({
            negotiationId,
            businessId: cleanText(businessId),
            categoryName: cleanText(categoryName),
          }),
        ]
      );
    }

    await client.query(
      `
        INSERT INTO thumbtack_leads (
          negotiation_id,
          job_number,
          customer_id,
          thumbtack_customer_id,
          business_id,
          thumbtack_status,
          category_name,
          customer_display_name,
          phone_e164,
          city,
          state,
          zip_code,
          requested_time_text,
          lead_price,
          raw_payload,
          updated_at
        )
        VALUES (
          $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
          $14::jsonb, $15::jsonb, NOW()
        )
        ON CONFLICT (negotiation_id)
        DO UPDATE SET
          job_number = EXCLUDED.job_number,
          customer_id = EXCLUDED.customer_id,
          thumbtack_customer_id = COALESCE(EXCLUDED.thumbtack_customer_id, thumbtack_leads.thumbtack_customer_id),
          business_id = COALESCE(EXCLUDED.business_id, thumbtack_leads.business_id),
          thumbtack_status = COALESCE(EXCLUDED.thumbtack_status, thumbtack_leads.thumbtack_status),
          category_name = COALESCE(EXCLUDED.category_name, thumbtack_leads.category_name),
          customer_display_name = COALESCE(EXCLUDED.customer_display_name, thumbtack_leads.customer_display_name),
          phone_e164 = COALESCE(EXCLUDED.phone_e164, thumbtack_leads.phone_e164),
          city = COALESCE(EXCLUDED.city, thumbtack_leads.city),
          state = COALESCE(EXCLUDED.state, thumbtack_leads.state),
          zip_code = COALESCE(EXCLUDED.zip_code, thumbtack_leads.zip_code),
          requested_time_text = COALESCE(EXCLUDED.requested_time_text, thumbtack_leads.requested_time_text),
          lead_price = COALESCE(EXCLUDED.lead_price, thumbtack_leads.lead_price),
          raw_payload = EXCLUDED.raw_payload,
          updated_at = NOW()
      `,
      [
        negotiationId,
        job.job_number,
        customer.id,
        cleanText(thumbtackCustomerId),
        cleanText(businessId),
        cleanText(thumbtackStatus),
        cleanText(categoryName),
        cleanText(customerDisplayName),
        normalizePhoneForStorage(phoneE164),
        cleanText(city),
        cleanText(state),
        cleanText(zipCode),
        cleanText(requestedTimeText),
        leadPrice == null ? null : JSON.stringify(leadPrice),
        JSON.stringify(rawPayload || {}),
      ]
    );

    await linkThumbtackMessages(client, job.job_number, negotiationId);
    await client.query('COMMIT');

    return {
      customer,
      job,
      isNewJob: !existingJob.rows[0],
    };
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export async function saveThumbtackMessage({
  messageId, negotiationId, sender = null, text = null, sentAt = null, rawPayload,
}) {
  messageId = cleanText(messageId);
  negotiationId = cleanText(negotiationId);
  if (!messageId) throw new Error('Thumbtack message is missing messageID.');
  if (!negotiationId) throw new Error('Thumbtack message is missing negotiationID.');
  await preserveThumbtackReceipt('message', negotiationId, messageId, rawPayload);
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await lockThumbtack(client);
    const prior = (await client.query(
      'SELECT negotiation_id, job_number FROM thumbtack_messages WHERE message_id = $1 FOR UPDATE',
      [messageId]
    )).rows[0];
    if (prior && prior.negotiation_id !== negotiationId) {
      throw new Error('Thumbtack message negotiation mismatch; receipt preserved for review.');
    }
    const { job } = await ensureThumbtackPlaceholder(client, negotiationId);
    if (prior?.job_number && String(prior.job_number) !== String(job.job_number)) {
      throw new Error('Thumbtack message job mismatch; receipt preserved for review.');
    }
    const validSentAt = sentAt && Number.isFinite(Date.parse(sentAt)) ? sentAt : null;
    const result = await client.query(`
      INSERT INTO thumbtack_messages (message_id, negotiation_id, job_number, sender, text, sent_at, raw_payload)
      VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
      ON CONFLICT (message_id) DO UPDATE SET
        job_number = COALESCE(thumbtack_messages.job_number, EXCLUDED.job_number),
        sender = COALESCE(EXCLUDED.sender, thumbtack_messages.sender),
        text = COALESCE(EXCLUDED.text, thumbtack_messages.text),
        sent_at = COALESCE(EXCLUDED.sent_at, thumbtack_messages.sent_at),
        raw_payload = EXCLUDED.raw_payload
      RETURNING *
    `, [messageId, negotiationId, job.job_number, cleanText(sender), cleanText(text),
        validSentAt, JSON.stringify(rawPayload || {})]);
    await linkThumbtackMessages(client, job.job_number, negotiationId);
    await client.query('COMMIT');
    return { message: result.rows[0], jobNumber: job.job_number };
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export async function saveThumbtackWebhookEvent({
  eventKey,
  eventType = null,
  negotiationId = null,
  messageId = null,
  rawPayload,
}) {
  const result = await pool.query(
    `
      INSERT INTO thumbtack_webhook_events (
        event_key,
        event_type,
        negotiation_id,
        message_id,
        raw_payload
      )
      VALUES ($1, $2, $3, $4, $5::jsonb)
      ON CONFLICT (event_key)
      DO NOTHING
      RETURNING *
    `,
    [
      eventKey,
      cleanText(eventType),
      cleanText(negotiationId),
      cleanText(messageId),
      JSON.stringify(rawPayload || {}),
    ]
  );

  return result.rows[0] || null;
}

export async function getJobByThumbtackNegotiationId(negotiationId) {
  const result = await pool.query(
    `SELECT * FROM jobs WHERE thumbtack_negotiation_id = $1 LIMIT 1`,
    [negotiationId]
  );
  return result.rows[0] || null;
}

export { pool };
