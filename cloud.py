"""X7 hosted entrypoint; credentials stay on server. No order endpoints."""
import os, hmac, base64, threading, asyncio, csv
from pathlib import Path
from http.server import ThreadingHTTPServer
from cryptography.hazmat.primitives import serialization
import dashboard as d

class CloudHandler(d.Handler):
    def do_GET(self):
        if self.path == '/healthz':
            self.send_response(200); self.send_header('Content-Length','2'); self.end_headers(); self.wfile.write(b'ok'); return
        expected='Basic '+base64.b64encode(('x7:'+os.environ['X7_DASHBOARD_PASSWORD']).encode()).decode()
        if not hmac.compare_digest(self.headers.get('Authorization','').encode(),expected.encode()):
            self.send_response(401); self.send_header('WWW-Authenticate','Basic realm="X7 BTC Pro"'); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length','0'); self.end_headers(); return
        super().do_GET()
    def end_headers(self):
        self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.send_header('Referrer-Policy','no-referrer'); super().end_headers()

def main():
    if len(os.environ.get('X7_DASHBOARD_PASSWORD',''))<16: raise SystemExit('Set a unique dashboard password of at least 16 characters in hosting secrets.')
    key_id=os.getenv('KALSHI_KEY_ID','').strip()
    pem=os.getenv('KALSHI_PRIVATE_KEY','')
    path=os.getenv('KALSHI_KEY_FILE','')
    if key_id:
        try: key=serialization.load_pem_private_key(pem.encode() if pem else Path(path).read_bytes(),password=None)
        except Exception: raise SystemExit('Kalshi key could not be loaded; check hosting secrets.')
        threading.Thread(target=lambda:asyncio.run(d.stream(key_id,key)),daemon=True).start()
    else: d.STATE['feed']='Public-only mode; benchmark unavailable'
    d.LOG=Path(os.environ.get('X7_DATA_DIR',str(d.ROOT)))/'observations.csv'
    d.LOG.parent.mkdir(parents=True,exist_ok=True)
    if d.LOG.exists():
        with d.LOG.open(newline='') as f:
            for row in csv.DictReader(f): d.RESULTS[row['ticker']]=row
    threading.Thread(target=d.poll,daemon=True).start()
    with ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),CloudHandler) as server: server.serve_forever()
if __name__=='__main__':main()
