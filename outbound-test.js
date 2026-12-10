// Owner-only outbound smoke test. No live customer dialing or automatic queue.
import crypto from 'node:crypto';
import { BUSINESS, isNormalOutboundAllowed } from './business-policy.js';

const TEST_CONTEXT = `
OWNER-ONLY OUTBOUND TEST: This call is to the owner, who is role-playing a customer.
The synthetic lead is Alex, requesting AC service because the AC is running but not cooling.
No appointment, address, or visit time is confirmed. Do not ask for information already supplied, but allow the test caller to correct it.
You initiated the call: introduce yourself as the virtual assistant for the company, explain the test service request, and ask if now is a good time to talk.
If the caller declines or asks to stop, politely finish the call. No real technician, booking, or notification is being dispatched. Role-play the normal closing: you will check with the technician and call back as soon as possible to confirm the requested appointment. In this test no actual callback is sent.
Human transfer is disabled in this test because the called number is the owner. Do not promise a transfer.
`;
const DEFAULT_BASE = 'https://speech-assistant-openai-gpt-live-1-node.onrender.com';
const TERMINAL = ['completed', 'busy', 'failed', 'no-answer', 'canceled'];
const SID = /^CA[0-9a-f]{32}$/i;
const ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const xml = (x) => String(x ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&apos;'}[c]));
const equal = (a,b) => { const x=Buffer.from(String(a ?? '')), y=Buffer.from(String(b ?? '')); return x.length===y.length && crypto.timingSafeEqual(x,y); };
const phone = (x) => { const s=String(x ?? '').replace(/\D/g,''); return s.length===10 ? '+1'+s : /^1\d{10}$/.test(s) ? '+'+s : ''; };
export function normalContactAllowedAt(date = new Date()) {
  const parts = new Intl.DateTimeFormat('en-US', { timeZone: BUSINESS.timezone, hour:'2-digit', minute:'2-digit', hourCycle:'h23' }).formatToParts(date);
  return isNormalOutboundAllowed(Number(parts.find(p=>p.type==='hour').value)*60+Number(parts.find(p=>p.type==='minute').value));
}
export function amdAction(value) {
  if (value === 'human') return 'human';
  if (['machine_end_beep','machine_end_silence','machine_end_other'].includes(value)) return 'voicemail';
  return 'hangup'; // Unknown and fax fail closed; never assume human.
}
export function twilioSignature(url, params, authToken) {
  let input = url;
  for (const key of Object.keys(params || {}).sort()) {
    const values = Array.isArray(params[key]) ? [...new Set(params[key].map(String))].sort() : [String(params[key] ?? '')];
    for (const value of values) input += key+value;
  }
  return crypto.createHmac('sha1',authToken).update(input).digest('base64');
}
export function createOutboundTest({pool, env=process.env, fetchImpl=globalThis.fetch}) {
  const secret=String(env.OUTBOUND_TEST_PASSWORD || '');
  const account=env.TWILIO_ACCOUNT_SID || '', auth=env.TWILIO_AUTH_TOKEN || '';
  const owner=phone(env.OWNER_PHONE_NUMBER), from=phone(BUSINESS.publicPhone);
  const base=String(env.OUTBOUND_PUBLIC_BASE_URL || env.RENDER_EXTERNAL_URL || DEFAULT_BASE).replace(/\/$/,'');
  const configured=secret.length>=32 && Boolean(account && auth && owner && from && owner!==from && /^https:\/\/[A-Za-z0-9.-]+$/.test(base));
  const asyncAmd = String(env.OUTBOUND_TEST_ASYNC_AMD || 'true').toLowerCase() !== 'false';
  let ready=false;
  const sign=(text)=>crypto.createHmac('sha256',secret).update(text).digest('hex');
  const streamToken=(id,sid)=>sign(`stream:${id}:${sid}`);
  function issueForm() {
    const id=crypto.randomUUID(), expires=Date.now()+10*60_000;
    return {id,expires,proof:sign(`form:${id}:${expires}`)};
  }
  function validForm(body) {
    const id=body?.id, expires=String(body?.expires || '');
    return typeof id==='string' && ID.test(id) && /^\d{13}$/.test(expires) && Number(expires)>=Date.now() && Number(expires)<=Date.now()+10*60_000 && equal(body?.proof,sign(`form:${id}:${expires}`));
  }
  function admin(request,reply) {
    reply.header('Cache-Control','no-store').header('X-Frame-Options','DENY').header('Referrer-Policy','no-referrer');
    if (!ready) { reply.code(503).send('Outbound test disabled. Configure OUTBOUND_TEST_PASSWORD (32+ characters).'); return false; }
    const header=String(request.headers.authorization || '');
    let ok=false;
    if (/^Basic /i.test(header)) {
      try { ok=equal(Buffer.from(header.slice(6),'base64').toString('utf8'),`owner:${secret}`); } catch {}
    }
    if (!ok) { reply.header('WWW-Authenticate','Basic realm="Mia owner test"').code(401).send('Authorization required'); return false; }
    return true;
  }
  function authorizedTwilio(request) {
    if (!ready || request.body?.AccountSid!==account) return false;
    return equal(request.headers['x-twilio-signature'],twilioSignature(base+request.raw.url,request.body,auth));
  }
  async function init() {
    if (!configured) { console.log('Outbound owner test: disabled'); return; }
    try {
      await pool.query(`CREATE TABLE IF NOT EXISTS outbound_owner_tests (
        attempt_id UUID PRIMARY KEY,
        job_number BIGINT NOT NULL UNIQUE REFERENCES jobs(job_number) ON DELETE CASCADE,
        call_sid TEXT UNIQUE,
        dispatch_state TEXT NOT NULL DEFAULT 'dispatching',
        twilio_status TEXT,
        answered_by TEXT,
        stream_claimed BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`);
      ready=true;
      console.log(`Outbound owner test: enabled; AMD=${asyncAmd ? 'async' : 'sync'}; automatic customer dialing: OFF`);
    } catch(e) { console.error('Outbound owner test initialization failed:',e.code || e.name); }
  }
  async function reserve(id) {
    const client=await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query('SELECT pg_advisory_xact_lock(74193052)');
      const prior=(await client.query('SELECT * FROM outbound_owner_tests WHERE attempt_id=$1',[id])).rows[0];
      if (prior) { await client.query('COMMIT'); return {row:prior,duplicate:true}; }
      const recent=(await client.query(`SELECT attempt_id FROM outbound_owner_tests WHERE created_at>NOW()-INTERVAL '30 seconds' OR (created_at>NOW()-INTERVAL '8 minutes' AND (twilio_status IS NULL OR NOT (twilio_status=ANY($1::text[]))) AND dispatch_state<>'rejected') LIMIT 1`,[TERMINAL])).rows[0];
      if (recent) { await client.query('COMMIT'); return {busy:true}; }
      const customer=(await client.query("INSERT INTO customers(name) VALUES ('OUTBOUND TEST - Alex') RETURNING id")).rows[0];
      const job=(await client.query(`INSERT INTO jobs(customer_id,source,status,category,problem_summary,service_fee_cents) VALUES ($1,'phone','open','hvac','TEST ONLY - AC running but not cooling',NULL) RETURNING job_number`,[customer.id])).rows[0];
      const row=(await client.query('INSERT INTO outbound_owner_tests(attempt_id,job_number) VALUES ($1,$2) RETURNING *',[id,job.job_number])).rows[0];
      await client.query(`INSERT INTO job_events(job_number,event_type,details) VALUES($1,'outbound_owner_test_created',$2::jsonb)`,[job.job_number,JSON.stringify({test:true,attemptId:id})]);
      await client.query('COMMIT'); return {row};
    } catch(e) { await client.query('ROLLBACK'); throw e; } finally { client.release(); }
  }
  async function dispatch(row) {
    const id=row.attempt_id;
    const payload=new URLSearchParams({To:owner,From:from,Url:`${base}/outbound-test/voice?id=${id}`,Method:'POST',MachineDetection:asyncAmd?'Enable':'DetectMessageEnd',AsyncAmd:asyncAmd?'true':'false',Timeout:'25',StatusCallback:`${base}/outbound-test/status?id=${id}`,StatusCallbackMethod:'POST',StatusCallbackEvent:'completed'});
    if (asyncAmd) { payload.set('AsyncAmdStatusCallback',`${base}/outbound-test/amd?id=${id}`); payload.set('AsyncAmdStatusCallbackMethod','POST'); }
    let state='unknown', sid=null;
    try {
      const resp=await fetchImpl(`https://api.twilio.com/2010-04-01/Accounts/${encodeURIComponent(account)}/Calls.json`,{method:'POST',headers:{Authorization:'Basic '+Buffer.from(`${account}:${auth}`).toString('base64'),'Content-Type':'application/x-www-form-urlencoded'},body:payload,signal:AbortSignal.timeout(15_000)});
      const data=await resp.json();
      if (resp.ok && SID.test(data.sid || '')) { state='accepted'; sid=data.sid; }
      else if (resp.status>=400 && resp.status<500) state='rejected';
      console.log(`Outbound test Twilio response: Job #${row.job_number} state=${state} HTTP=${resp.status}`);
    } catch(e) { console.warn(`Outbound test dispatch uncertain: Job #${row.job_number} ${e.name}`); }
    // Never retry an ambiguous POST: Twilio may already have accepted it.
    await pool.query(`UPDATE outbound_owner_tests SET dispatch_state=$2,call_sid=COALESCE(call_sid,$3),updated_at=NOW() WHERE attempt_id=$1 AND (call_sid IS NULL OR $3::text IS NULL OR call_sid=$3)`,[id,state,sid]);
    return {state,sid};
  }
  async function claimStream(id,sid,token) {
    if (!ready || !ID.test(id || '') || !SID.test(sid || '') || !equal(token,streamToken(id,sid))) return null;
    const client=await pool.connect();
    try {
      await client.query('BEGIN');
      const row=(await client.query(`UPDATE outbound_owner_tests SET stream_claimed=TRUE,updated_at=NOW() WHERE attempt_id=$1 AND call_sid=$2 AND (answered_by='human' OR ($3::boolean AND answered_by='pending')) AND stream_claimed=FALSE AND (twilio_status IS NULL OR NOT (twilio_status=ANY($4::text[]))) AND created_at>NOW()-INTERVAL '15 minutes' RETURNING job_number`,[id,sid,asyncAmd,TERMINAL])).rows[0];
      if (!row) { await client.query('ROLLBACK'); return null; }
      const job=(await client.query('UPDATE jobs SET twilio_call_sid=$2,updated_at=NOW() WHERE job_number=$1 AND (twilio_call_sid IS NULL OR twilio_call_sid=$2) RETURNING *',[row.job_number,sid])).rows[0];
      if (!job) throw Error('Outbound test Job missing or already linked to another call');
      await client.query('COMMIT');
      return {job,owner,base};
    } catch(e) { await client.query('ROLLBACK'); throw e; } finally { client.release(); }
  }
  function register(app) {
    app.get('/outbound-test',async(request,reply)=>{
      if (!admin(request,reply)) return;
      const form=issueForm();
      return reply.type('text/html; charset=utf-8').send(`<!doctype html><html><meta name="viewport" content="width=device-width,initial-scale=1"><title>Mia outbound test</title><body style="font:18px system-ui;max-width:620px;margin:50px auto;padding:20px"><h1>Mia — owner-only test</h1><p>This makes one real call to your configured owner phone ending in ${xml(owner.slice(-4))}. Twilio charges may apply.</p><p>No Thumbtack customer will be called. Manual owner test is allowed outside normal contact hours.</p><form method="post" action="/outbound-test"><input type="hidden" name="id" value="${form.id}"><input type="hidden" name="expires" value="${form.expires}"><input type="hidden" name="proof" value="${form.proof}"><button style="font:inherit;padding:12px">Call my phone</button></form></body></html>`);
    });
    app.post('/outbound-test',async(request,reply)=>{
      if (!admin(request,reply)) return;
      if (!validForm(request.body)) return reply.code(403).send({ok:false,error:'invalid_or_expired_form'});
      const result=await reserve(request.body.id);
      if (result.busy) return reply.code(409).send({ok:false,error:'recent_or_active_test_call',note:'Check Twilio call status before starting another test.'});
      if (result.duplicate) return {ok:true,duplicate:true,jobNumber:result.row.job_number,dispatchState:result.row.dispatch_state};
      console.log(`Outbound owner test reserved: Job #${result.row.job_number}; normal contact hours=${normalContactAllowedAt()}`);
      const outcome=await dispatch(result.row);
      return {ok:outcome.state==='accepted',jobNumber:result.row.job_number,dispatchState:outcome.state,note:outcome.state==='unknown'?'Do not retry until you check Twilio call logs.':'Only the owner number can be called.'};
    });
    app.post('/outbound-test/voice',async(request,reply)=>{
      if (!authorizedTwilio(request)) return reply.code(403).send('Forbidden');
      const id=request.query?.id, sid=request.body?.CallSid;
      if (!ID.test(id || '') || !SID.test(sid || '')) return reply.code(400).send('Invalid call');
      const webhookAt=Date.now();
      const answered=asyncAmd ? 'pending' : String(request.body.AnsweredBy || 'unknown');
      const row=(await pool.query(`UPDATE outbound_owner_tests SET call_sid=COALESCE(call_sid,$2),answered_by=COALESCE(answered_by,$3),updated_at=NOW() WHERE attempt_id=$1 AND (call_sid IS NULL OR call_sid=$2) AND dispatch_state<>'rejected' AND created_at>NOW()-INTERVAL '15 minutes' RETURNING *`,[id,sid,answered])).rows[0];
      if (!row) return reply.code(404).send('Test not found');
      const action=asyncAmd && row.answered_by==='pending' ? 'connect_pending' : amdAction(row.answered_by);
      console.log(`Outbound AMD: Job #${row.job_number} answeredBy=${row.answered_by} action=${action}`);
      let body='<Hangup/>';
      if (!asyncAmd && action==='voicemail') body=`<Say>${xml(`Hi, this is Mia, the virtual assistant for ${BUSINESS.name}. This is an outbound service-call test. Thank you.`)}</Say><Hangup/>`;
      if (action==='human' || action==='connect_pending') body=`<Connect><Stream url="${xml(base.replace(/^https:/,'wss:')+'/media-stream')}"><Parameter name="OutboundTestId" value="${xml(id)}"/><Parameter name="OutboundTestToken" value="${streamToken(id,sid)}"/><Parameter name="AnswerWebhookMs" value="${webhookAt}"/></Stream></Connect><Hangup/>`;
      return reply.type('text/xml').send(`<?xml version="1.0" encoding="UTF-8"?><Response>${body}</Response>`);
    });
    app.post('/outbound-test/amd',async(request,reply)=>{
      if (!asyncAmd || !authorizedTwilio(request)) return reply.code(403).send('Forbidden');
      const id=request.query?.id, sid=request.body?.CallSid, answered=String(request.body?.AnsweredBy || '');
      if (!ID.test(id || '') || !SID.test(sid || '') || !['human','machine_start','machine_end_beep','machine_end_silence','machine_end_other','fax','unknown'].includes(answered)) return reply.code(400).send('Invalid AMD result');
      const row=(await pool.query(`UPDATE outbound_owner_tests SET call_sid=COALESCE(call_sid,$2),answered_by=$3,updated_at=NOW()
        WHERE attempt_id=$1 AND (call_sid IS NULL OR call_sid=$2) AND dispatch_state<>'rejected'
        AND (answered_by IS NULL OR answered_by='pending' OR answered_by=$3)
        AND (twilio_status IS NULL OR NOT (twilio_status=ANY($4::text[]))) AND created_at>NOW()-INTERVAL '15 minutes' RETURNING job_number`,[id,sid,answered,TERMINAL])).rows[0];
      if (!row) return reply.code(204).send();
      console.log(`Outbound async AMD: Job #${row.job_number} answeredBy=${answered} detection_ms=${request.body.MachineDetectionDuration || 'unknown'}`);
      // Fast mode is only for owner tests. Non-human results stop the live test.
      // No voicemail message is promised here; synchronous mode retains that test.
      if (answered!=='human') {
        try {
          const resp=await fetchImpl(`https://api.twilio.com/2010-04-01/Accounts/${encodeURIComponent(account)}/Calls/${encodeURIComponent(sid)}.json`,{method:'POST',headers:{Authorization:'Basic '+Buffer.from(`${account}:${auth}`).toString('base64'),'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams({Status:'completed'}),signal:AbortSignal.timeout(8000)});
          if (!resp.ok) { console.warn(`Outbound AMD stop failed: HTTP ${resp.status}`); return reply.code(502).send('Unable to stop test call'); }
        } catch(e) { console.warn('Outbound AMD stop failed:',e.name); return reply.code(502).send('Unable to stop test call'); }
      }
      return reply.code(204).send();
    });
    app.post('/outbound-test/status',async(request,reply)=>{
      if (!authorizedTwilio(request)) return reply.code(403).send('Forbidden');
      const id=request.query?.id, sid=request.body?.CallSid, status=request.body?.CallStatus;
      if (!ID.test(id || '') || !SID.test(sid || '') || !TERMINAL.includes(status)) return reply.code(400).send('Invalid status');
      const row=(await pool.query(`UPDATE outbound_owner_tests SET call_sid=COALESCE(call_sid,$2),twilio_status=$3,updated_at=NOW() WHERE attempt_id=$1 AND (call_sid IS NULL OR call_sid=$2) RETURNING job_number`,[id,sid,status])).rows[0];
      if (row) console.log(`Outbound test final status: Job #${row.job_number} ${status}`);
      return reply.code(204).send();
    });
  }
  return {init,register,claimStream,context:TEST_CONTEXT,opening:`Hi, this is Mia, the virtual assistant for ${BUSINESS.name}. I'm calling about your AC service request. Is now a good time?`};
}
