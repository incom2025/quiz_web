"""Lecture quiz engine. Server-side state machine, SQLite, optional Google Sheets."""
import csv, io, os, json, secrets, hashlib, hmac, time, sqlite3, re, random, statistics, unicodedata, threading
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path
from contextlib import contextmanager, asynccontextmanager
from html import escape
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse, PlainTextResponse
from starlette.middleware.trustedhost import TrustedHostMiddleware

ROOT = Path(__file__).resolve().parent
DB = Path(os.getenv('QUIZ_DB', str(ROOT/'data'/'quiz_agent.db')))
DB.parent.mkdir(parents=True, exist_ok=True)
KYIV = ZoneInfo('Europe/Kyiv')
RNG = random.SystemRandom()
ADMIN_KEY = os.getenv('ADMIN_KEY','')
SECURE = os.getenv('COOKIE_SECURE','1') != '0'
GSHEET_ID = os.getenv('GSHEET_ID','').strip()
GOOGLE_SA_JSON = os.getenv('GOOGLE_SA_JSON','')
MAX_UPLOAD = 5_000_000
H = lambda x: escape(str(x if x is not None else ''), quote=True)
now = time.time
def dt(ts): return datetime.fromtimestamp(ts, KYIV).strftime('%Y-%m-%d %H:%M:%S')
def norm(s):
    s = unicodedata.normalize('NFKC', str(s)).casefold().strip()
    s = re.sub(r'[’ʼ‘`]', "'", s)
    s = re.sub(r'[‐‑‒–—−]', '-', s)
    return re.sub(r'\s*-\s*','-',re.sub(r'\s+',' ',s))
def digest(s): return hashlib.sha256(s.encode()).hexdigest()
def token(): return secrets.token_urlsafe(32)
def csrf(): return secrets.token_urlsafe(24)
def fail(msg, status=400): raise HTTPException(status, msg)
def clean(s, n=150):
    s=str(s or '').strip()
    if not s or len(s)>n or any(ord(c)<32 for c in s): fail('Некоректне або порожнє поле.')
    return s
@contextmanager
def db(write=False):
    c=sqlite3.connect(DB, timeout=15)
    c.row_factory=sqlite3.Row
    c.execute('PRAGMA foreign_keys=ON')
    c.execute('PRAGMA busy_timeout=15000')
    try:
        if write: c.execute('BEGIN IMMEDIATE')
        yield c
        if write: c.commit()
    except BaseException:
        c.rollback()
        raise
    finally: c.close()
def init():
    with db() as c:
        c.execute('PRAGMA journal_mode=WAL')
        c.executescript("""
CREATE TABLE IF NOT EXISTS courses(id INTEGER PRIMARY KEY, title TEXT NOT NULL, term TEXT NOT NULL, sheet TEXT NOT NULL UNIQUE, UNIQUE(title,term));
CREATE TABLE IF NOT EXISTS groups(id INTEGER PRIMARY KEY, course INTEGER REFERENCES courses(id), name TEXT NOT NULL, norm TEXT NOT NULL, UNIQUE(course,norm));
CREATE TABLE IF NOT EXISTS students(id INTEGER PRIMARY KEY, grp INTEGER REFERENCES groups(id), surname TEXT NOT NULL, name TEXT NOT NULL, sn TEXT NOT NULL, nn TEXT NOT NULL, source TEXT NOT NULL, code TEXT, UNIQUE(grp,sn,nn));
CREATE TABLE IF NOT EXISTS banks(id INTEGER PRIMARY KEY, course INTEGER REFERENCES courses(id), lecture INTEGER NOT NULL, filename TEXT NOT NULL, questions TEXT NOT NULL, UNIQUE(course,lecture));
CREATE TABLE IF NOT EXISTS tests(id INTEGER PRIMARY KEY, course INTEGER REFERENCES courses(id), lecture INTEGER, kind TEXT NOT NULL, start REAL NOT NULL, end REAL NOT NULL, duration INTEGER NOT NULL, count INTEGER NOT NULL, bank_snapshot TEXT NOT NULL, label TEXT NOT NULL, created REAL NOT NULL, UNIQUE(course,label));
CREATE TABLE IF NOT EXISTS allowed_groups(test INTEGER REFERENCES tests(id), grp INTEGER REFERENCES groups(id), PRIMARY KEY(test,grp));
CREATE TABLE IF NOT EXISTS grants(test INTEGER REFERENCES tests(id), student INTEGER REFERENCES students(id), PRIMARY KEY(test,student));
CREATE TABLE IF NOT EXISTS attempts(id TEXT PRIMARY KEY, test INTEGER REFERENCES tests(id), student INTEGER REFERENCES students(id), auth TEXT NOT NULL, csrf TEXT NOT NULL, started REAL NOT NULL, deadline REAL NOT NULL, finished REAL, status TEXT NOT NULL, score INTEGER NOT NULL DEFAULT 0, qset TEXT NOT NULL, current INTEGER NOT NULL DEFAULT 0, issued REAL, presence_at INTEGER NOT NULL, presence_code TEXT, presence_issued REAL, presence_status TEXT NOT NULL DEFAULT 'pending', review TEXT NOT NULL DEFAULT 'unreviewed', note TEXT NOT NULL DEFAULT '', UNIQUE(test,student));
CREATE TABLE IF NOT EXISTS answers(attempt TEXT REFERENCES attempts(id), idx INTEGER, choice INTEGER NOT NULL, correct INTEGER NOT NULL, issued REAL NOT NULL, answered REAL NOT NULL, PRIMARY KEY(attempt,idx));
CREATE TABLE IF NOT EXISTS events(attempt TEXT REFERENCES attempts(id), ts REAL, kind TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS mismatches(id INTEGER PRIMARY KEY, ts REAL, course INTEGER, test INTEGER, surname TEXT, name TEXT, grp TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS admins(hash TEXT PRIMARY KEY, csrf TEXT, expiry REAL);
CREATE TABLE IF NOT EXISTS sync(course INTEGER PRIMARY KEY REFERENCES courses(id), revision INTEGER NOT NULL DEFAULT 0, synced INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '', last_success REAL);
CREATE TABLE IF NOT EXISTS history(course INTEGER REFERENCES courses(id), student INTEGER REFERENCES students(id), label TEXT, score REAL, PRIMARY KEY(course,student,label));
""")
        c.commit()
def query(sql,args=()):
    with db() as c: return c.execute(sql,args).fetchall()
def one(c, sql, args=()):
    row=c.execute(sql,args).fetchone()
    if row is None: fail('Запис не знайдено.',404)
    return row
def redirect(url): return RedirectResponse(url,303)
def cookie(resp,k,v,age): resp.set_cookie(k,v,max_age=age,httponly=True,samesite='strict',secure=SECURE,path='/')
def auth_admin(req,c):
    a=req.cookies.get('qa_admin','')
    row=c.execute('SELECT * FROM admins WHERE hash=? AND expiry>?',(digest(a),now())).fetchone() if a else None
    if not row: fail('Увійдіть через /admin/login',401)
    return row
def validate(form, expected):
    if not hmac.compare_digest(str(form.get('csrf','')),expected): fail('Недійсний токен форми.',403)
def dirty(c,course):
    c.execute('INSERT INTO sync(course,revision) VALUES(?,1) ON CONFLICT(course) DO UPDATE SET revision=revision+1',(course,))
def add_course(c,title,term):
    existing=c.execute('SELECT id FROM courses WHERE title=? AND term=?',(title,term)).fetchone()
    if existing: return existing['id']
    sheet='QA_'+secrets.token_hex(5)+'_'+re.sub(r'[:\\/\?\*\[\]]','_',title)[:55]
    return c.execute('INSERT INTO courses(title,term,sheet) VALUES(?,?,?)',(title,term,sheet)).lastrowid
def add_group(c,course,g):
    c.execute('INSERT OR IGNORE INTO groups(course,name,norm) VALUES(?,?,?)',(course,g,norm(g)))
    return one(c,'SELECT id FROM groups WHERE course=? AND norm=?',(course,norm(g)))['id']
def add_student(c,course,group,surname,name,source):
    gid=add_group(c,course,group)
    c.execute('INSERT OR IGNORE INTO students(grp,surname,name,sn,nn,source) VALUES(?,?,?,?,?,?)',(gid,surname,name,norm(surname),norm(name),source))
    if source=='Деканат':
        c.execute("UPDATE students SET source='Деканат' WHERE grp=? AND sn=? AND nn=?",(gid,norm(surname),norm(name)))
    return one(c,'SELECT id FROM students WHERE grp=? AND sn=? AND nn=?',(gid,norm(surname),norm(name)))['id']
def decode_csv(data):
    try: return data.decode('utf-8-sig')
    except UnicodeDecodeError: 
        try: return data.decode('cp1251')
        except UnicodeDecodeError: fail('CSV має бути UTF-8 або Windows-1251.')
def parse_questions(data):
    s=decode_csv(data)
    try: dialect=csv.Sniffer().sniff(s[:4096], delimiters=',;\t')
    except csv.Error: dialect=csv.excel
    reader=csv.DictReader(io.StringIO(s),dialect=dialect)
    needed={'Question','A','B','C','D','Prav_vid'}
    if not needed.issubset(set(reader.fieldnames or [])): fail('Колонки CSV: Question,A,B,C,D,Prav_vid.')
    out=[]; seen=set()
    for row in reader:
        question=(row.get('Question') or '').strip()
        opts=[(row.get(k) or '').strip() for k in 'ABCD']
        correct=(row.get('Prav_vid') or '').strip().upper()
        if not question or not all(opts) or correct not in 'ABCD' or len(correct)!=1: fail(f'Некоректний рядок CSV: {reader.line_num}.')
        if len(set(opts))!=4: fail(f'Повтор варіантів відповіді в рядку {reader.line_num}.')
        key=(question,tuple(opts),correct)
        if key not in seen:
            seen.add(key); out.append({'q':question,'opts':opts,'correct':'ABCD'.index(correct)})
    if len(out)<5: fail('Потрібно щонайменше 5 коректних питань.')
    return out
def register_bank(c,course,lecture,filename,questions):
    c.execute('INSERT INTO banks(course,lecture,filename,questions) VALUES(?,?,?,?) ON CONFLICT(course,lecture) DO UPDATE SET filename=excluded.filename,questions=excluded.questions',(course,lecture,filename,json.dumps(questions,ensure_ascii=False)))
def by_counts(banks,kind,lecture,count,mode):
    if kind=='lecture':
        b=[r for r in banks if r['lecture']==lecture]
        if len(b)!=1 or len(json.loads(b[0]['questions']))<count: fail('Немає банку або недостатньо питань.')
        return [(b[0],count)]
    if len(banks)==10: allocation=[5]*10
    elif mode=='balanced' and 1<=len(banks)<=50:
        n,r=divmod(50,len(banks)); allocation=[n+(i<r) for i in range(len(banks))]
    else: fail('Правило 50 = 5 × 10 потребує рівно 10 банків. Для іншої кількості лекцій явно виберіть рівномірний розподіл.')
    if any(len(json.loads(b['questions']))<n for b,n in zip(banks,allocation)): fail('Недостатньо питань у банку.')
    return list(zip(banks,allocation))
def make_qset(snapshot):
    qs=[]
    for item in snapshot:
        for q in RNG.sample(item['questions'],item['count']):
            order=list(range(4)); RNG.shuffle(order)
            qs.append({'q':q['q'],'opts':[q['opts'][i] for i in order],'correct':order.index(q['correct']),'lecture':item['lecture']})
    RNG.shuffle(qs)
    return qs
def finish(c,a,status,when=None):
    if a['status']!='active': return
    when=min(when or now(),a['deadline'])
    c.execute("UPDATE attempts SET status=?,finished=?,presence_status=CASE WHEN presence_status='pending' THEN 'not_completed' ELSE presence_status END WHERE id=? AND status='active'",(status,when,a['id']))
    course=one(c,'SELECT course FROM tests WHERE id=?',(a['test'],))['course']
    dirty(c,course)
def expire(c):
    for a in c.execute("SELECT * FROM attempts WHERE status='active' AND deadline<=?",(now(),)).fetchall(): finish(c,a,'expired',a['deadline'])
def presence_refresh(c,a):
    if a['presence_issued'] and a['presence_status']=='pending' and now()>a['presence_issued']+30:
        c.execute("UPDATE attempts SET presence_status='missed' WHERE id=?",(a['id'],))
        return one(c,'SELECT * FROM attempts WHERE id=?',(a['id'],))
    return a
def attempt_auth(req,c,aid):
    a=one(c,'SELECT * FROM attempts WHERE id=?',(aid,))
    if not hmac.compare_digest(a['auth'],digest(req.cookies.get('qa_attempt',''))): fail('Недійсна сесія студента.',403)
    if a['status']=='active' and now()>=a['deadline']:
        finish(c,a,'expired',a['deadline']); a=one(c,'SELECT * FROM attempts WHERE id=?',(aid,))
    return a
def signals(c,a):
    rows=c.execute('SELECT answered-issued dt FROM answers WHERE attempt=? ORDER BY idx',(a['id'],)).fetchall()
    vals=[max(0,r['dt']) for r in rows]
    out=[]
    if a['finished'] and len(vals)>=20 and a['finished']-a['started']<len(vals)*8: out.append('Мала сумарна тривалість')
    if sum(x<2 for x in vals)>=5: out.append('Щонайменше 5 відповідей менш ніж за 2 с')
    if len(vals)>=8 and statistics.mean(vals)>0 and statistics.pstdev(vals)/statistics.mean(vals)<.12: out.append('Низька варіативність інтервалів')
    if a['presence_status'] in ('missed','failed','not_completed'): out.append('Перевірку присутності не завершено')
    n=c.execute("SELECT count(*) FROM events WHERE attempt=? AND kind='hidden'",(a['id'],)).fetchone()[0]
    if n>=3: out.append(f'Вкладка приховувалась {n} разів')
    return out,vals,n

def safe_csv_cell(value):
    # Prevent spreadsheet formula injection in downloaded CSVs.
    if isinstance(value,str) and value.startswith(('=','+','-','@','\t','\r')): return "'"+value
    return value
def csv_download(name,header,rows):
    s=io.StringIO(); w=csv.writer(s); w.writerow(header)
    for row in rows: w.writerow([safe_csv_cell(x) for x in row])
    return StreamingResponse(iter([s.getvalue().encode('utf-8-sig')]),media_type='text/csv',headers={'Content-Disposition':f'attachment; filename="{name}"','Cache-Control':'no-store'})


def sync_status(c,course):
    r=c.execute('SELECT * FROM sync WHERE course=?',(course,)).fetchone()
    if not r: return '<p>Ще немає змін для синхронізації.</p>'
    last=dt(r['last_success']) if r['last_success'] else 'ще не виконано'
    state='Оновлення в черзі' if r['revision']>r['synced'] else 'Актуально'
    return f'<p class="muted">{H(state)} · останній запис: {H(last)}'+(f' · помилка: {H(r["last_error"])}' if r['last_error'] else '')+'</p>'

def matrix(c,course):
    students=c.execute('SELECT s.*,g.name group_name FROM students s JOIN groups g ON g.id=s.grp WHERE g.course=? ORDER BY g.name,s.sn,s.nn',(course,)).fetchall()
    tests=c.execute('SELECT id,label FROM tests WHERE course=? ORDER BY start,id',(course,)).fetchall()
    hist=c.execute('SELECT DISTINCT label FROM history WHERE course=? ORDER BY label',(course,)).fetchall()
    labels=[r['label'] for r in hist]+[r['label'] for r in tests]
    vals={(r['student'],r['label']):r['score'] for r in c.execute('SELECT student,label,score FROM history WHERE course=?',(course,))}
    vals.update({(r['student'],r['label']):r['score'] for r in c.execute("SELECT a.student,t.label,a.score FROM attempts a JOIN tests t ON t.id=a.test WHERE t.course=? AND a.status!='active'",(course,))})
    rows=[['Surname','Name','Group',*labels,'TotalPoints','Attendance']]
    for s in students:
        scores=[vals.get((s['id'],l),'') for l in labels]
        numeric=[x for x in scores if isinstance(x,(int,float))]
        rows.append([s['surname'],s['name'],s['group_name'],*scores,sum(numeric),len(numeric)])
    return rows

def sync_google(course):
    import gspread
    from google.oauth2.service_account import Credentials
    with db() as c:
        cr=one(c,'SELECT * FROM courses WHERE id=?',(course,))
        rev=one(c,'SELECT revision FROM sync WHERE course=?',(course,))['revision']
        rows=matrix(c,course)
    gc=gspread.authorize(Credentials.from_service_account_info(json.loads(GOOGLE_SA_JSON),scopes=['https://www.googleapis.com/auth/spreadsheets']))
    sh=gc.open_by_key(GSHEET_ID)
    try: ws=sh.worksheet(cr['sheet'])
    except gspread.WorksheetNotFound:
        ws=sh.add_worksheet(title=cr['sheet'],rows=max(100,len(rows)+10),cols=max(20,len(rows[0])+5))
    # Own generated worksheet only; existing source sheets are never edited.
    if ws.row_count<len(rows) or ws.col_count<len(rows[0]): ws.resize(rows=max(ws.row_count,len(rows)),cols=max(ws.col_count,len(rows[0])))
    ws.update(values=rows,range_name='A1',value_input_option='RAW')
    with db(True) as c: c.execute('UPDATE sync SET synced=?,last_error=?,last_success=? WHERE course=?',(rev,'',now(),course))
def google_read(worksheet):
    import gspread
    from google.oauth2.service_account import Credentials
    if not GSHEET_ID or not GOOGLE_SA_JSON: fail('Немає Google Sheets credentials.')
    return gspread.authorize(Credentials.from_service_account_info(json.loads(GOOGLE_SA_JSON),scopes=['https://www.googleapis.com/auth/spreadsheets.readonly'])).open_by_key(GSHEET_ID).worksheet(worksheet).get_all_values()
def import_roster(c,course,rows,history=False):
    if not rows: fail('Порожній список.')
    header=[norm(x) for x in rows[0]]
    aliases=[('surname','прізвище'),('name','ім\'я','ім’я','імя'),('group','група')]
    try: idx=[next(i for i,h in enumerate(header) if h in a) for a in aliases]
    except StopIteration: fail('Потрібні колонки Surname,Name,Group (або Прізвище,Ім’я,Група).')
    n=0
    for row in rows[1:]:
        if not any(str(x).strip() for x in row): continue
        if len(row)<=max(idx): fail('Неповний рядок списку.')
        s,name,g=[clean(row[i]) for i in idx]
        if history:
            matches=c.execute('SELECT s.id,g.norm FROM students s JOIN groups g ON g.id=s.grp WHERE g.course=? AND s.sn=? AND s.nn=?',(course,norm(s),norm(name))).fetchall()
            exact=[r for r in matches if r['norm']==norm(g)]
            if not exact:
                reason='Імпорт історії: група не відповідає реєстру' if matches else 'Імпорт історії: ПІБ не знайдено у реєстрі'
                c.execute('INSERT INTO mismatches(ts,course,test,surname,name,grp,reason) VALUES(?,?,?,?,?,?,?)',(now(),course,None,s,name,g,reason))
                continue
            sid=exact[0]['id']
        else: sid=add_student(c,course,g,s,name,'Деканат')
        if history:
            for i,h in enumerate(rows[0]):
                # Import only historical date columns, not derived totals.
                if not re.fullmatch(r'\d{4}-\d{2}-\d{2}',h.strip()) or i>=len(row) or not str(row[i]).strip(): continue
                try: score=float(str(row[i]).replace(',','.'))
                except ValueError: continue
                if not 0<=score<=1000: continue
                c.execute('INSERT INTO history(course,student,label,score) VALUES(?,?,?,?) ON CONFLICT(course,student,label) DO UPDATE SET score=excluded.score',(course,sid,'Архів '+h.strip(),score))
        n+=1
    dirty(c,course)
    return n

stop=threading.Event()
def background():
    retry={}
    while not stop.wait(10):
        try:
            with db(True) as c: expire(c); c.execute('DELETE FROM admins WHERE expiry<?',(now(),))
            if GSHEET_ID and GOOGLE_SA_JSON:
                for row in query('SELECT course FROM sync WHERE revision>synced ORDER BY course'):
                    if stop.is_set(): break
                    cid=row['course']
                    previous,delay=retry.get(cid,(0,10))
                    if now()<previous: continue
                    try:
                        sync_google(cid); retry.pop(cid,None)
                    except Exception as e:
                        delay=min(300,max(30,delay*2)); retry[cid]=(now()+delay,delay)
                        # Do not log credentials or raw student rows.
                        with db(True) as c: c.execute('UPDATE sync SET last_error=? WHERE course=?',(type(e).__name__,row['course']))
        except Exception as e:
            print('Background:',type(e).__name__,flush=True)

@asynccontextmanager
async def lifespan(app):
    if len(ADMIN_KEY)<12: raise RuntimeError('Set ADMIN_KEY (at least 12 characters) before starting.')
    init(); stop.clear()
    worker=threading.Thread(target=background,daemon=True); worker.start()
    yield
    stop.set(); worker.join(timeout=2)
app=FastAPI(lifespan=lifespan,docs_url=None,redoc_url=None,openapi_url=None)

CSS="""*{box-sizing:border-box}body{font-family:system-ui,sans-serif;color:#172638;background:#f4f6f8;margin:0;line-height:1.5}header{background:#123047;color:white;padding:17px 5vw;display:flex;justify-content:space-between;align-items:center}header a{color:white;text-decoration:none}main{max-width:1320px;margin:32px auto;padding:0 20px}h1,h2,h3{line-height:1.2}h1{font-size:28px;margin:0 0 20px}h2{font-size:20px;margin:0 0 15px}section,.panel{background:white;border:1px solid #dce4eb;padding:22px;border-radius:12px;margin:0 0 20px}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:16px}.grid section{margin:0}label{display:block;font-weight:600;margin:8px 0 4px}input,select,textarea,button{font:inherit;border-radius:6px;padding:9px 11px;border:1px solid #bfcbd6;width:100%;background:white}select[multiple]{height:120px}button,.button{background:#0a6674;color:white;border:0;cursor:pointer;padding:11px 15px;border-radius:6px;text-decoration:none;display:inline-block;font-weight:600;width:auto;margin-top:13px}button:hover,.button:hover{background:#084d58}a{color:#076374}small,.muted{color:#516479}.bad{background:#fff5e6;border-left:4px solid #c67b1c;padding:12px}.good{background:#e4f4ee;padding:12px}.scroll{overflow:auto}table{border-collapse:collapse;width:100%;font-size:14px}th,td{text-align:left;border-bottom:1px solid #e4e9ee;padding:9px;vertical-align:top}th{background:#edf3f5;white-space:nowrap}nav{display:flex;gap:14px;flex-wrap:wrap;margin-bottom:20px}.student{max-width:760px;margin:0 auto}.option{display:block;padding:16px;border:1px solid #d6dfe4;border-radius:8px;margin:10px 0;font-weight:500;white-space:pre-wrap;cursor:pointer}.option:has(input:checked){border:2px solid #0a6674;background:#e7f5f5}.option input{width:auto;margin-right:12px}pre.q{white-space:pre-wrap;overflow-wrap:anywhere;font-family:inherit;font-size:21px;font-weight:600}.timer{font-size:23px;font-variant-numeric:tabular-nums;color:#075967;font-weight:700}progress{width:100%;height:14px}details{margin:10px 0}summary{cursor:pointer;font-weight:600}.tag{border-radius:5px;background:#e5edf1;padding:3px 8px;font-size:12px}.row{display:flex;gap:12px;align-items:end;flex-wrap:wrap}.row>*{flex:1;min-width:130px}.smallform{display:inline}.smallform button{margin:0}.foot{font-size:13px;color:#5e6c7a;margin-top:20px}"""
def page(title,body,admin=False,status=200):
    top='<a href="/admin">Консоль викладача</a>' if admin else '<a href="/">Лекційне тестування</a>'
    return HTMLResponse(f'<!doctype html><html lang="uk"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{H(title)}</title><style>{CSS}</style><header>{top}<span>Quiz Agent</span></header><main>{body}</main></html>',status_code=status)
def fld(label,name,value='',typ='text',required=True,extra=''):
    return f'<label for="{name}">{H(label)}</label><input id="{name}" name="{name}" type="{typ}" value="{H(value)}" {"required" if required else ""} {extra}>'
def select(label,name,opts,chosen=None,multi=False,required=True):
    return f'<label for="{name}">{H(label)}</label><select id="{name}" name="{name}" {"multiple" if multi else ""} {"required" if required else ""}>'+''.join(f'<option value="{H(v)}" {"selected" if str(v)==str(chosen) else ""}>{H(t)}</option>' for v,t in opts)+'</select>'
def form(action,content,sub,ct='',extra=''):
    return f'<form method="post" action="{action}" {extra}>'+ (f'<input type="hidden" name="csrf" value="{H(ct)}">' if ct else '')+content+f'<button type="submit">{H(sub)}</button></form>'
def tab(headers,rows):
    return '<div class="scroll"><table><thead><tr>'+''.join(f'<th>{H(x)}</th>' for x in headers)+'</tr></thead><tbody>'+''.join('<tr>'+''.join(f'<td>{x}</td>' for x in row)+'</tr>' for row in rows)+'</tbody></table></div>'
def section(title,content): return f'<section><h2>{H(title)}</h2>{content}</section>'
def intv(f,key,minv=1,maxv=10000):
    try: x=int(f.get(key,0))
    except (ValueError,TypeError): fail('Очікується ціле число.')
    if not minv<=x<=maxv: fail(f'Поле {key} поза межами.')
    return x
def local_stamp(date,clock):
    try: return datetime.fromisoformat(f'{date}T{clock}').replace(tzinfo=KYIV).timestamp()
    except (ValueError,TypeError): fail('Некоректна дата або час.')
@app.exception_handler(HTTPException)
async def http_error(req,ex):
    return page('Повідомлення',f'<div class="student panel"><h1>{H(ex.detail)}</h1><p><a href="/">На головну</a> · <a href="/admin/login">Вхід викладача</a></p></div>',status=ex.status_code)
@app.middleware('http')
async def headers(req,call_next):
    resp=await call_next(req)
    resp.headers['Cache-Control']='no-store'
    resp.headers['X-Content-Type-Options']='nosniff'
    resp.headers['X-Frame-Options']='DENY'
    resp.headers['Referrer-Policy']='no-referrer'
    resp.headers['Content-Security-Policy']="default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; form-action 'self'; base-uri 'none'"
    return resp

@app.get('/ping')
def ping(): return PlainTextResponse('ok')
@app.get('/')
def index():
    tests=query('SELECT t.*,c.title,c.term FROM tests t JOIN courses c ON c.id=t.course WHERE start<=? AND end>? ORDER BY start',(now(),now()))
    opts=[(r['id'],f"{r['title']} · {r['term']} · {r['label']} — останній старт {dt(r['end']-r['duration']*60)}") for r in tests]
    body='<div class="student"><h1>Тестування після лекції</h1>'
    if not opts: body+='<section>Зараз немає відкритих тестів. Перевірте час у викладача.</section>'
    else:
        body+=section('Вхід студента',form('/start',select('Доступний тест','test',opts)+fld('Прізвище','surname')+fld('Ім’я','name')+fld('Академічна група','grp')+fld('Особистий код від викладача','code',typ='password')+'<p class="muted">Питання подаються по одному. Фіксуються час відповідей, приховування вкладки та результат короткої перевірки присутності. Сигнали аналізуються викладачем і самі по собі не є доказом порушення.</p>', 'Почати тест'))
    body+='<p><a href="/admin/login">Вхід викладача</a></p></div>'
    return page('Тестування',body)
@app.post('/start')
async def start(req:Request):
    f=await req.form()
    test=intv(f,'test'); surname=clean(f.get('surname')); name=clean(f.get('name')); grp=clean(f.get('grp')); code=clean(f.get('code'),200)
    error=None
    with db(True) as c:
        expire(c); t=one(c,'SELECT * FROM tests WHERE id=?',(test,))
        if not t['start']<=now()<t['end']: fail('Часове вікно закрите.',403)
        roster=c.execute('SELECT s.*,g.norm gn FROM students s JOIN groups g ON g.id=s.grp WHERE g.course=? AND s.sn=? AND s.nn=?',(t['course'],norm(surname),norm(name))).fetchall()
        matches=[r for r in roster if r['gn']==norm(grp)]
        if not matches:
            reason='Група не відповідає реєстру' if roster else 'Прізвище / ім’я не відповідає реєстру'
            c.execute('INSERT INTO mismatches(ts,course,test,surname,name,grp,reason) VALUES(?,?,?,?,?,?,?)',(now(),t['course'],test,surname,name,grp,reason)); error='Дані не збігаються з реєстром. Зверніться до викладача.'
        elif not matches[0]['code'] or not hmac.compare_digest(matches[0]['code'],digest(code)):
            error='Не вдалося підтвердити особистий код.'
        else:
            s=matches[0]
            if not c.execute('SELECT 1 FROM allowed_groups WHERE test=? AND grp=?',(test,s['grp'])).fetchone(): fail('Група не допущена до цього тесту.',403)
            if t['kind']!='lecture' and not c.execute('SELECT 1 FROM grants WHERE test=? AND student=?',(test,s['id'])).fetchone(): fail('Немає індивідуального допуску до перездачі.',403)
            prev=c.execute('SELECT * FROM attempts WHERE test=? AND student=?',(test,s['id'])).fetchone()
            if prev and prev['status']!='active': fail('Спробу вже завершено.',409)
            if prev:
                # Resume only on the same browser; never let an additional login take over.
                if not hmac.compare_digest(prev['auth'],digest(req.cookies.get('qa_attempt',''))): fail('Спроба вже активна в іншій сесії. Зверніться до викладача.',409)
                return redirect('/quiz/'+prev['id'])
            started=now()
            if started+t['duration']*60>t['end']: fail('До закриття вікна залишилось менше повної тривалості тесту. Зверніться до викладача.',403)
            if req.cookies.get('qa_attempt') and c.execute("SELECT 1 FROM attempts WHERE auth=? AND status='active'",(digest(req.cookies['qa_attempt']),)).fetchone(): fail('У цьому браузері вже є активний тест.',409)
            aid=token(); auth=token(); deadline=started+t['duration']*60
            qs=make_qset(json.loads(t['bank_snapshot']))
            pos=RNG.randint(max(1,len(qs)//3),max(1,2*len(qs)//3))
            c.execute('INSERT INTO attempts(id,test,student,auth,csrf,started,deadline,status,qset,presence_at) VALUES(?,?,?,?,?,?,?,?,?,?)',(aid,test,s['id'],digest(auth),csrf(),started,deadline,'active',json.dumps(qs,ensure_ascii=False),pos))
    if error: fail(error,403)
    res=redirect('/quiz/'+aid); cookie(res,'qa_attempt',auth,86400); return res

def quiz_script(seconds,aid,ct):
    # No future question or correct answer is sent to the client.
    return f"""<script>
    const end=performance.now()+{max(0,seconds)*1000};function tick(){{let r=Math.max(0,Math.ceil((end-performance.now())/1000));document.getElementById('timer').textContent=Math.floor(r/60)+':'+String(r%60).padStart(2,'0');if(r===0)location.reload();}}
    tick();setInterval(tick,250);document.addEventListener('visibilitychange',()=>{{if(document.hidden){{fetch('/event/{aid}',{{method:'POST',headers:{{'Content-Type':'application/x-www-form-urlencoded'}},body:new URLSearchParams({{csrf:'{ct}',kind:'hidden'}}),keepalive:true}}).catch(()=>{{}})}}}});
    </script>"""
@app.get('/quiz/{aid}')
def quiz(req:Request,aid:str):
    with db(True) as c:
        a=attempt_auth(req,c,aid); a=presence_refresh(c,a)
        qs=json.loads(a['qset'])
        if a['status']!='active':
            return page('Результат',f'<div class="student panel"><h1>Тест завершено</h1><p class="timer">{a["score"]} / {len(qs)}</p><p>Час: {max(0,round(a["finished"]-a["started"]))} с · Відповідей: {a["current"]}</p><p>Результат збережено. Ознаки доброчесності за потреби розглядає викладач.</p><a href="/">На головну</a></div>')
        idx=a['current']
        if idx>=len(qs):
            finish(c,a,'completed'); return redirect('/quiz/'+aid)
        rem=max(1,int(a['deadline']-now()+.999))
        body=f'<div class="student"><section><div class="row"><strong>Питання {idx+1} з {len(qs)}</strong><div class="timer" id="timer"></div></div><progress value="{idx}" max="{len(qs)}"></progress>'
        if idx>=a['presence_at'] and a['presence_status']=='pending':
            if not a['presence_issued']:
                codes=RNG.sample(range(100,1000),4); target=RNG.choice(codes)
                c.execute('UPDATE attempts SET presence_code=?,presence_issued=? WHERE id=?',(json.dumps({'target':target,'codes':codes}),now(),aid))
                a=one(c,'SELECT * FROM attempts WHERE id=?',(aid,))
            challenge=json.loads(a['presence_code'])
            opts=''.join(f'<label class="option"><input type="radio" name="choice" value="{x}" required>{x}</label>' for x in challenge['codes'])
            body+=f'<h2>Перевірка присутності</h2><p>Оберіть число <strong>{challenge["target"]}</strong> протягом 30 секунд. Це не впливає на бали.</p>'+form('/presence/'+aid,opts,'Підтвердити',a['csrf'])+f'<script>setTimeout(()=>location.reload(),{max(100,round((a["presence_issued"]+30-now())*1000)+100)})</script>'
        else:
            if a['issued'] is None: c.execute('UPDATE attempts SET issued=? WHERE id=?',(now(),aid))
            q=qs[idx]; opts=''.join(f'<label class="option"><input type="radio" name="choice" value="{i}" required>{H(x)}</label>' for i,x in enumerate(q['opts']))
            body+=f'<pre class="q">{H(q["q"])}</pre>'+form('/answer/'+aid,f'<input type="hidden" name="idx" value="{idx}">'+opts,'Наступне питання' if idx+1<len(qs) else 'Завершити',a['csrf'])
        body+='</section><p class="muted">Відповідь зберігається після натискання кнопки. Повернення до попередніх питань недоступне.</p></div>'+quiz_script(rem,aid,a['csrf'])
        return page('Поточне питання',body)
@app.post('/answer/{aid}')
async def answer(req:Request,aid:str):
    f=await req.form()
    with db(True) as c:
        a=attempt_auth(req,c,aid); validate(f,a['csrf']); a=presence_refresh(c,a)
        if a['status']!='active': return redirect('/quiz/'+aid)
        idx=intv(f,'idx',0,1000); choice=intv(f,'choice',0,3)
        if idx!=a['current'] or a['issued'] is None or (idx>=a['presence_at'] and a['presence_status']=='pending'): fail('Питання або послідовність неактуальні.',409)
        qs=json.loads(a['qset']); at=now()
        if at>=a['deadline']: finish(c,a,'expired',a['deadline']); return redirect('/quiz/'+aid)
        correct=int(choice==qs[idx]['correct'])
        c.execute('INSERT INTO answers VALUES(?,?,?,?,?,?)',(aid,idx,choice,correct,a['issued'],at))
        c.execute('UPDATE attempts SET current=current+1,score=score+?,issued=NULL WHERE id=?',(correct,aid))
        if idx+1==len(qs): finish(c,one(c,'SELECT * FROM attempts WHERE id=?',(aid,)),'completed',at)
    return redirect('/quiz/'+aid)
@app.post('/presence/{aid}')
async def presence(req:Request,aid:str):
    f=await req.form()
    with db(True) as c:
        a=attempt_auth(req,c,aid); validate(f,a['csrf']); a=presence_refresh(c,a)
        if a['status']=='active' and a['presence_status']=='pending' and a['presence_issued'] and a['current']>=a['presence_at']:
            result='passed' if intv(f,'choice',100,999)==json.loads(a['presence_code'])['target'] else 'failed'
            c.execute('UPDATE attempts SET presence_status=? WHERE id=?',(result,aid))
    return redirect('/quiz/'+aid)
@app.post('/event/{aid}')
async def event(req:Request,aid:str):
    f=await req.form()
    with db(True) as c:
        a=attempt_auth(req,c,aid); validate(f,a['csrf'])
        if a['status']=='active' and f.get('kind')=='hidden':
            last=c.execute('SELECT max(ts) FROM events WHERE attempt=?',(aid,)).fetchone()[0]
            if not last or now()-last>=1: c.execute('INSERT INTO events VALUES(?,?,?)',(aid,now(),'hidden'))
    return {'ok':True}

@app.get('/admin/login')
def login_page(): return page('Вхід викладача','<div class="student">'+section('Консоль викладача',form('/admin/login',fld('Ключ адміністратора','key',typ='password'),'Увійти'))+'</div>')
_login_fail={}
@app.post('/admin/login')
async def login(req:Request):
    f=await req.form(); key=str(f.get('key','')); ip=req.client.host if req.client else 'unknown'
    attempts=[t for t in _login_fail.get(ip,[]) if now()-t<300]
    if len(attempts)>=8: fail('Забагато спроб. Спробуйте через 5 хвилин.',429)
    if not ADMIN_KEY or not hmac.compare_digest(key,ADMIN_KEY):
        _login_fail[ip]=attempts+[now()]; fail('Невірний ключ.',403)
    _login_fail.pop(ip,None)
    tok=token()
    with db(True) as c: c.execute('INSERT INTO admins VALUES(?,?,?)',(digest(tok),csrf(),now()+3600*8))
    res=redirect('/admin'); cookie(res,'qa_admin',tok,3600*8); return res
@app.get('/admin/config')
def old_admin(): return redirect('/admin')
@app.get('/admin')
def admin(req:Request,course:int=0,day:str='',q:str='',group:str=''):
    with db(True) as c:
        try: au=auth_admin(req,c)
        except HTTPException: return redirect('/admin/login')
        ct=au['csrf']; expire(c)
        courses=c.execute('SELECT * FROM courses ORDER BY title,term').fetchall()
        if not course and courses: course=courses[0]['id']
        cr=c.execute('SELECT * FROM courses WHERE id=?',(course,)).fetchone()
        course_opts=[(x['id'],x['title']+' · '+x['term']) for x in courses]
        body='<h1>Консоль викладача</h1><nav><a href="#settings">Тестування</a><a href="#roster">Групи і студенти</a><a href="#banks">Банки питань</a><a href="#results">Результати</a><a href="#integrity">Перевірка</a></nav>'
        body+=section('Предмет і семестр','<div class="grid">'+('<form method="get" action="/admin">'+select('Обрати предмет','course',course_opts,course)+'<button>Відкрити</button></form>' if courses else '<p>Створіть предмет.</p>')+form('/admin/action', '<input type="hidden" name="action" value="course">'+fld('Назва предмету','title')+fld('Рік / семестр','term','2026–2027 / 1'), 'Створити предмет',ct)+'</div>')
        if not cr: return page('Консоль викладача',body,True)
        def af(action,fields,button,upload=False):
            return form('/admin/action',f'<input type="hidden" name="course" value="{course}"><input type="hidden" name="action" value="{action}">'+fields,button,ct,'enctype="multipart/form-data"' if upload else '')
        gs=c.execute('SELECT * FROM groups WHERE course=? ORDER BY name',(course,)).fetchall()
        students=c.execute('SELECT s.*,g.name group_name FROM students s JOIN groups g ON g.id=s.grp WHERE g.course=? ORDER BY g.name,s.sn,s.nn',(course,)).fetchall()
        banks=c.execute('SELECT * FROM banks WHERE course=? ORDER BY lecture',(course,)).fetchall()
        tests=c.execute('SELECT * FROM tests WHERE course=? ORDER BY start DESC',(course,)).fetchall()
        today=datetime.now(KYIV).date().isoformat(); day=day or today
        body+='<a id="settings"></a>'+section('Планування тестування',af('test',select('Тип','kind',[('lecture','Після лекції'),('K1','Талон К1'),('K2','Талон К2'),('commission','Комісія')])+ '<div class="row">'+fld('Номер лекції (для звичайного тесту)','lecture','1','number',extra='min="1" max="100"')+fld('Кількість питань (лекція)','count','30','number',extra='min="3" max="100"')+fld('Тривалість, хв','duration','15','number',extra='min="1" max="180"')+'</div>'+select('Розподіл для К1/К2/комісії','mode',[('strict','5 × 10 лекцій = 50'),('balanced','50 по всіх наявних лекціях (рівномірно)')])+fld('Номери лекцій для перездачі (необов’язково, через кому)','retake_lectures',required=False)+ '<div class="row">'+fld('Дата','date',today,'date')+fld('Початок','start','09:00','time')+fld('Кінець','end','10:00','time')+'</div>'+select('Допущені групи (Ctrl для кількох)','groups',[(g['id'],g['name']) for g in gs],multi=True)+'<p class="muted">Файл визначається номером лекції зі списку банків нижче. Для перездачі обсяг фіксовано 50; після створення видайте індивідуальний допуск.</p>','Створити тест'))
        body+=section('Заплановані тести',tab(['Тест','Часове вікно','Питань / хв','Файли','Групи','Допуск'],[(H(t['label']),H(dt(t['start'])+' — '+dt(t['end'])),H(f"{t['count']} / {t['duration']}"),H(', '.join(f"{x['filename']} ({x['count']})" for x in json.loads(t['bank_snapshot']))),H(', '.join(r[0] for r in c.execute('SELECT g.name FROM groups g JOIN allowed_groups a ON a.grp=g.id WHERE a.test=?',(t['id'],)))), (af('grant',f'<input type="hidden" name="test" value="{t["id"]}">'+select('Студент','student',[(s['id'],s['surname']+' '+s['name']+' · '+s['group_name']) for s in students]),'Допустити') if t['kind']!='lecture' else 'За списком групи')) for t in tests]))
        body+='<a id="roster"></a><div class="grid">'+section('Додати групу',af('group',fld('Академічна група','grp'),'Додати'))+section('Додати студента',af('student',select('Група','gid',[(g['id'],g['name']) for g in gs])+fld('Прізвище','surname')+fld('Ім’я','name'),'Додати'))+section('Імпорт реєстру',af('roster',fld('CSV із Деканату','file',typ='file',extra='accept=".csv"')+'<label><input type="checkbox" name="history" value="1" style="width:auto"> Лише історичні бали з колонок дат (зіставлення з наявним реєстром)</label>','Імпортувати CSV',True)+af('google_roster',fld('Назва наявного аркуша Google Sheets','worksheet')+'<label><input type="checkbox" name="history" value="1" style="width:auto"> Лише історичні оцінки з колонок дат (зіставлення з наявним реєстром)</label>','Прочитати Google Sheets')+'<p class="muted">Використовуйте перевірений список Деканату. Старий аркуш із результатами може містити помилки й не є офіційним реєстром.</p>')+'</div>'
        body+=section('Студенти та особисті коди',f'<p>У реєстрі: {len(students)}. Коди відображаються лише при видачі. Передайте їх індивідуально.</p>'+af('codes','<p>CSV лише для студентів без коду.</p>','Видати нові коди')+tab(['Прізвище','Ім’я','Група','Джерело','Доступ'],[(H(s['surname']),H(s['name']),H(s['group_name']),H(s['source']),('Видано' if s['code'] else 'Не видано')+af('code',f'<input type="hidden" name="student" value="{s["id"]}">','Новий код')) for s in students]))
        existing=[p.name for p in ROOT.glob('questions*.csv')]
        body+='<a id="banks"></a><div class="grid">'+section('Завантажити банк CSV',af('bank',fld('Лекція','lecture','1','number')+fld('Файл','file',typ='file',extra='accept=".csv"'),'Завантажити',True))+section('Файл з початкового проєкту',af('existing_bank',fld('Лекція','lecture','1','number')+select('Файл','filename',[(p,p) for p in sorted(existing)]),'Прив’язати файл')+af('bulk_banks',select('Набір','pattern',[('Prof_Python','Професійний Python (15 файлів)'),('funk_program','Функційне програмування (наявні 7 файлів)')]),'Імпортувати наявні банки'))+'</div>'
        body+=section('Банки предмету',tab(['Лекція','Назва файлу','Питань'],[(H(b['lecture']),H(b['filename']),H(len(json.loads(b['questions'])))) for b in banks]))
        body+='<a id="results"></a>'+section('Статистика за день',f'<form method="get" action="/admin"><input type="hidden" name="course" value="{course}">'+fld('Дата','day',day,'date')+'<button>Показати</button></form>')
        attempts=c.execute('SELECT a.*,t.label,t.course,t.count,s.surname,s.name,g.name grp FROM attempts a JOIN tests t ON t.id=a.test JOIN students s ON s.id=a.student JOIN groups g ON g.id=s.grp WHERE t.course=? ORDER BY a.started DESC',(course,)).fetchall()
        daily=[a for a in attempts if datetime.fromtimestamp(a['started'],KYIV).date().isoformat()==day]
        body+=section('Активність за групами',tab(['Група','Зареєстровано','Завершили тест повністю','Розпочали','Унікальних завершених / прострочених'],[(H(g['name']),H(sum(s['group_name']==g['name'] for s in students)),H(len({a['student'] for a in daily if a['grp']==g['name'] and a['status']=='completed'})),H(len({a['student'] for a in daily if a['grp']==g['name']})),H(len({a['student'] for a in daily if a['grp']==g['name'] and a['status']!='active'}))) for g in gs]))
        body+=section('Пошук студента',f'<form method="get" action="/admin"><input type="hidden" name="course" value="{course}">'+fld('Прізвище та/або ім’я','q',q,required=False)+fld('Група','group',group,required=False)+'<button>Знайти</button></form>'+tab(['Прізвище','Ім’я','Група','Тестів','Сума балів'],[(H(s['surname']),H(s['name']),H(s['group_name']),H(m[-1]),H(m[-2])) for s,m in zip(students,matrix(c,course)[1:]) if (not q or norm(q) in norm(s['surname']+' '+s['name'])) and (not group or norm(group)==norm(s['group_name']))]))
        body+=section('Таблиця результатів',f'<p><a class="button" href="/admin/matrix/{course}">CSV оцінок</a> <a class="button" href="/admin/timing/{course}">CSV часових даних</a></p><p>Google Sheets: аркуш <strong>{H(cr["sheet"])}</strong>. '+('Автосинхронізація ввімкнена.' if GSHEET_ID and GOOGLE_SA_JSON else 'Автосинхронізація вимкнена: задайте GSHEET_ID і GOOGLE_SA_JSON.')+'</p>'+af('sync','<p>Поставити оновлення таблиці в чергу.</p>','Синхронізувати')+sync_status(c,course)+tab(matrix(c,course)[0],[[H(x) for x in row] for row in matrix(c,course)[1:]]))
        body+='<a id="integrity"></a>'+section('Перевірка збігів із реєстром',tab(['Час','Прізвище','Ім’я','Група','Причина'],[(H(dt(r['ts'])),H(r['surname']),H(r['name']),H(r['grp']),H(r['reason'])) for r in c.execute('SELECT m.* FROM mismatches m WHERE m.course=? ORDER BY m.ts DESC LIMIT 200',(course,))]))
        status={'active':'В процесі','completed':'Завершено','expired':'Час вичерпано'}
        presence={'pending':'Очікується','passed':'Пройдено','failed':'Помилка','missed':'Пропущено','not_completed':'Не завершено'}
        rows=[]
        for a in attempts:
            sig,vals,hidden=signals(c,a)
            elapsed=(a['finished'] or min(now(),a['deadline']))-a['started']
            rows.append([H(a['surname']+' '+a['name']),H(a['grp']),H(a['label']),H(status[a['status']]),H(f"{a['score']}/{a['count']}"),H(dt(a['started'])),H(dt(a['finished']) if a['finished'] else '—'),H(f'{elapsed:.0f}'),H(f'{statistics.median(vals):.1f}' if vals else '—'),H(presence[a['presence_status']]),H('; '.join(sig) or 'Немає сигналів'),H(a['review']+': '+a['note']),af('review',f'<input type="hidden" name="attempt" value="{H(a["id"])}">'+select('Розгляд','review',[('unreviewed','Не розглянуто'),('explained','Пояснено / немає підстав'),('followup','Потрібна додаткова перевірка')],a['review'])+fld('Нотатка','note',a['note'],required=False),'Зберегти')])
        body+=section('Часова реалізація й сигнали для перевірки','<p class="bad">Сигнал — це не висновок про використання ШІ. Вікно браузера, час та перевірка присутності не встановлюють особу і не можуть виключити інший пристрій. Бал не зменшується автоматично.</p>'+tab(['Студент','Група','Тест','Статус','Бал','Початок','Кінець','Час, с','Медіана, с','Присутність','Сигнали','Розгляд','Дія'],rows))
        body+=form('/admin/logout','', 'Вийти',ct)
        return page('Консоль викладача',body,True)
@app.post('/admin/logout')
async def logout(req:Request):
    f=await req.form()
    with db(True) as c:
        a=auth_admin(req,c); validate(f,a['csrf']); c.execute('DELETE FROM admins WHERE hash=?',(a['hash'],))
    r=redirect('/admin/login'); r.delete_cookie('qa_admin'); return r
@app.post('/admin/action')
async def action(req:Request):
    f=await req.form(max_files=1,max_fields=1000)
    act=str(f.get('action',''))
    with db() as c: au=auth_admin(req,c); validate(f,au['csrf'])
    google_rows=None; uploaded=None
    if act in ('bank','roster'):
        file=f.get('file')
        if not hasattr(file,'read'): fail('Виберіть файл CSV.')
        uploaded=await file.read(MAX_UPLOAD+1)
        if len(uploaded)>MAX_UPLOAD: fail('Файл перевищує 5 МБ.')
    if act=='google_roster':
        import asyncio
        try: google_rows=await asyncio.to_thread(google_read,clean(f.get('worksheet')))
        except HTTPException: raise
        except Exception as e: fail('Google Sheets: '+type(e).__name__)
    with db(True) as c:
        au=auth_admin(req,c); validate(f,au['csrf'])
        if act=='course':
            course=add_course(c,clean(f.get('title')),clean(f.get('term'))); dirty(c,course)
            return redirect(f'/admin?course={course}')
        course=intv(f,'course'); one(c,'SELECT * FROM courses WHERE id=?',(course,))
        if act=='group':
            add_group(c,course,clean(f.get('grp'))); dirty(c,course)
        elif act=='student':
            g=one(c,'SELECT * FROM groups WHERE id=? AND course=?',(intv(f,'gid'),course))
            add_student(c,course,g['name'],clean(f.get('surname')),clean(f.get('name')),'Додано викладачем'); dirty(c,course)
        elif act in ('roster','google_roster'):
            if google_rows is None:
                s=decode_csv(uploaded)
                try: dialect=csv.Sniffer().sniff(s[:4096],delimiters=',;\t')
                except csv.Error: dialect=csv.excel
                google_rows=list(csv.reader(io.StringIO(s),dialect=dialect))
            import_roster(c,course,google_rows,f.get('history')=='1')
        elif act in ('bank','existing_bank'):
            lecture=intv(f,'lecture',1,100)
            if act=='existing_bank':
                filename=clean(f.get('filename'))
                if filename not in {p.name for p in ROOT.glob('questions*.csv')}: fail('Невідомий файл.')
                uploaded=(ROOT/filename).read_bytes()
            else: filename=Path(str(f.get('file').filename)).name
            register_bank(c,course,lecture,filename,parse_questions(uploaded))
        elif act=='bulk_banks':
            pattern=f.get('pattern')
            if pattern not in ('Prof_Python','funk_program'): fail('Невідомий набір.')
            paths=sorted(ROOT.glob(f'questions_lecture*_100_{pattern}.csv'))
            for p in paths:
                lecture=int(re.search(r'lecture(\d+)',p.name)[1])
                register_bank(c,course,lecture,p.name,parse_questions(p.read_bytes()))
        elif act=='test':
            kind=str(f.get('kind')); lecture=intv(f,'lecture',1,100); count=intv(f,'count',3,100); duration=intv(f,'duration',1,180)
            if kind not in ('lecture','K1','K2','commission'): fail('Невідомий тип тесту.')
            start=local_stamp(f.get('date'),f.get('start')); end=local_stamp(f.get('date'),f.get('end'))
            if end<=start or end-start<duration*60: fail('Вікно повинно бути не коротшим за тривалість тесту.')
            groups=[]
            for v in f.getlist('groups'):
                try: gid=int(v)
                except ValueError: fail('Некоректна група.')
                one(c,'SELECT id FROM groups WHERE id=? AND course=?',(gid,course)); groups.append(gid)
            if not groups: fail('Оберіть групи.')
            banks=c.execute('SELECT * FROM banks WHERE course=? ORDER BY lecture',(course,)).fetchall()
            if kind!='lecture' and str(f.get('retake_lectures','')).strip():
                try: chosen=set(int(i.strip()) for i in str(f['retake_lectures']).split(','))
                except ValueError: fail('Номери лекцій мають бути цілими числами через кому.')
                banks=[b for b in banks if b['lecture'] in chosen]
                if {b['lecture'] for b in banks}!=chosen: fail('Не всі вибрані лекції мають банк.')
            allocation=by_counts(banks,kind,lecture,count,f.get('mode'))
            snap=[{'lecture':b['lecture'],'filename':b['filename'],'questions':json.loads(b['questions']),'count':n} for b,n in allocation]
            label=f'{f.get("date")} · '+(f'Л{lecture}' if kind=='lecture' else kind)+' · '+str(f.get('start'))
            if c.execute('SELECT 1 FROM tests WHERE course=? AND label=?',(course,label)).fetchone(): fail('Тест з такою датою, часом і типом уже існує.')
            tid=c.execute('INSERT INTO tests(course,lecture,kind,start,end,duration,count,bank_snapshot,label,created) VALUES(?,?,?,?,?,?,?,?,?,?)',(course,lecture if kind=='lecture' else None,kind,start,end,duration,count if kind=='lecture' else 50,json.dumps(snap,ensure_ascii=False),label,now())).lastrowid
            for gid in set(groups): c.execute('INSERT INTO allowed_groups VALUES(?,?)',(tid,gid))
            dirty(c,course)
        elif act=='grant':
            tid=intv(f,'test'); sid=intv(f,'student')
            one(c,"SELECT id FROM tests WHERE id=? AND course=? AND kind!='lecture'",(tid,course))
            one(c,'SELECT s.id FROM students s JOIN allowed_groups a ON a.grp=s.grp WHERE s.id=? AND a.test=?',(sid,tid))
            c.execute('INSERT OR IGNORE INTO grants VALUES(?,?)',(tid,sid))
        elif act in ('code','codes'):
            if act=='code':
                ss=[one(c,'SELECT s.*,g.name group_name FROM students s JOIN groups g ON g.id=s.grp WHERE s.id=? AND g.course=?',(intv(f,'student'),course))]
            else: ss=c.execute('SELECT s.*,g.name group_name FROM students s JOIN groups g ON g.id=s.grp WHERE g.course=? AND s.code IS NULL',(course,)).fetchall()
            rows=[]
            for s in ss:
                code=secrets.token_hex(8)
                c.execute('UPDATE students SET code=? WHERE id=?',(digest(code),s['id']))
                rows.append([s['surname'],s['name'],s['group_name'],code])
            return csv_download('student_access_codes.csv',['Surname','Name','Group','AccessCode'],rows)
        elif act=='review':
            aid=clean(f.get('attempt')); review=str(f.get('review')); note=str(f.get('note',''))[:500]
            if review not in ('unreviewed','explained','followup'): fail('Невідомий статус.')
            one(c,'SELECT a.id FROM attempts a JOIN tests t ON t.id=a.test WHERE a.id=? AND t.course=?',(aid,course))
            c.execute('UPDATE attempts SET review=?,note=? WHERE id=?',(review,note,aid))
        elif act=='sync': dirty(c,course)
        else: fail('Невідома дія.')
    return redirect(f'/admin?course={course}')
@app.get('/admin/matrix/{course}')
def export_matrix(req:Request,course:int):
    with db(True) as c:
        auth_admin(req,c); expire(c); one(c,'SELECT id FROM courses WHERE id=?',(course,)); rows=matrix(c,course)
    return csv_download('quiz_matrix.csv',rows[0],rows[1:])
@app.get('/admin/timing/{course}')
def export_timing(req:Request,course:int):
    with db(True) as c:
        auth_admin(req,c); expire(c); rows=[]
        for a in c.execute('SELECT a.*,t.label,s.surname,s.name,g.name grp FROM attempts a JOIN tests t ON t.id=a.test JOIN students s ON s.id=a.student JOIN groups g ON g.id=s.grp WHERE t.course=?',(course,)):
            sig,vals,hidden=signals(c,a)
            rows.append([a['surname'],a['name'],a['grp'],a['label'],a['status'],a['score'],dt(a['started']),dt(a['finished']) if a['finished'] else '',round((a['finished'] or min(now(),a['deadline']))-a['started'],2),a['current'],a['presence_status'],hidden,'; '.join(sig),json.dumps([round(v,3) for v in vals]),a['review'],a['note']])
    return csv_download('quiz_timing.csv',['Surname','Name','Group','Test','Status','Score','StartKyiv','EndKyiv','DurationSeconds','Answered','Presence','HiddenEvents','Signals','ResponseSeconds','Review','Note'],rows)
