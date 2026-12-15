import json
import os
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from hdfs import InsecureClient


client = InsecureClient(os.getenv("WEBHDFS_URL", "http://namenode:9870"), user="root")
ROOT = "/hdfs-data"
HTML = """<!doctype html><html lang="fr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Météo Kafka</title><style>body{font:16px system-ui;background:#101827;color:#e8eef9;margin:0;padding:32px;max-width:1100px;margin:auto}h1{font-size:32px}select{font:inherit;padding:9px;background:#1f3048;color:white;border:1px solid #53667c;border-radius:6px}section{background:#1b2940;border-radius:12px;padding:20px;margin:18px 0}canvas{width:100%;height:220px}table{border-collapse:collapse;width:100%}td,th{text-align:left;padding:8px;border-bottom:1px solid #394b60}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:18px}.grid section{margin:0}small{color:#aac0d7}</style>
<h1>Météo en direct et historique</h1><p><select id="place"></select> <small id="status"></small></p>
<div class="grid"><section><h2>Température</h2><canvas id="temperature"></canvas></section><section><h2>Vent</h2><canvas id="wind"></canvas></section></div>
<div class="grid"><section><h2>Alertes par niveau</h2><div id="alerts"></div></section><section><h2>Codes météo historiques</h2><div id="codes"></div></section></div>
<section><h2>Comparaison des villes du pays</h2><div id="comparison"></div></section>
<section><h2>Profil saisonnier</h2><div id="profile"></div></section><section><h2>Records climatiques</h2><div id="records"></div></section>
<section><h2>Anomalies récentes</h2><div id="anomalies"></div></section>
<script>
const $=id=>document.getElementById(id);
function table(rows){if(!rows.length)return '<p>Aucune donnée.</p>';let keys=Object.keys(rows[0]);return '<table><tr>'+keys.map(k=>'<th>'+k+'</th>').join('')+'</tr>'+rows.map(r=>'<tr>'+keys.map(k=>'<td>'+String(r[k]??'')+'</td>').join('')+'</tr>').join('')+'</table>'}
function draw(id,values,color){let c=$(id),d=window.devicePixelRatio||1;c.width=c.clientWidth*d;c.height=220*d;let ctx=c.getContext('2d');ctx.scale(d,d);let w=c.clientWidth,h=220;ctx.clearRect(0,0,w,h);if(!values.length)return;let lo=Math.min(...values),hi=Math.max(...values);if(lo===hi){lo--;hi++}ctx.strokeStyle='#53667c';ctx.beginPath();ctx.moveTo(38,10);ctx.lineTo(38,h-24);ctx.lineTo(w-8,h-24);ctx.stroke();ctx.fillStyle='#aac0d7';ctx.fillText(hi.toFixed(1),2,18);ctx.fillText(lo.toFixed(1),2,h-27);ctx.strokeStyle=color;ctx.lineWidth=2;ctx.beginPath();values.forEach((v,i)=>{let x=40+i*(w-52)/Math.max(values.length-1,1),y=12+(hi-v)*(h-40)/(hi-lo);i?ctx.lineTo(x,y):ctx.moveTo(x,y)});ctx.stroke()}
async function load(){let [country,city]=$('place').value.split('|');if(!city)return;let r=await fetch('/api/data?country='+encodeURIComponent(country)+'&city='+encodeURIComponent(city));let d=await r.json();if(!r.ok){$('status').textContent=d.error;return}let history=d.history,live=d.live;$('status').textContent=history.length+' jours historiques, '+live.length+' mesures en direct';let series=live.length?live:history;draw('temperature',series.map(x=>Number(x.temperature)).filter(Number.isFinite),'#ffb35c');draw('wind',series.map(x=>Number(x.windspeed)).filter(Number.isFinite),'#65cde7');$('alerts').innerHTML=table(['wind','heat'].flatMap(type=>['level_1','level_2'].map(level=>({type,level,nombre:live.filter(x=>x[type+'_alert_level']===level).length}))));$('codes').innerHTML=table(d.country_codes);$('comparison').innerHTML=table(d.comparison);$('profile').innerHTML=table(d.profile.map(x=>({mois:x.month,temperature:x.temp_mean?.toFixed(1),vent:x.wind_mean?.toFixed(1),probabilite_alerte:x.alert_probability?.toFixed(2)})));$('records').innerHTML=table(d.records);$('anomalies').innerHTML=table(d.anomalies.slice(-20).reverse().map(x=>({date:x.event_time,type:x.anomaly_type,observe:x.observed_value,attendu:x.expected_value})))}
async function init(){try{let places=await(await fetch('/api/places')).json();$('place').innerHTML=places.map(p=>'<option value="'+p.country+'|'+p.city+'">'+p.city+', '+p.country+'</option>').join('');$('place').onchange=load;await load();setInterval(load,30000)}catch(e){$('status').textContent=e.message}}init();
</script></html>"""


def read_lines(path):
    if client.status(path, strict=False) is None:
        return []
    with client.read(path, encoding="utf-8") as reader:
        return [json.loads(line) for line in reader if line.strip()]


class Handler(BaseHTTPRequestHandler):
    def send_json(self, value, status=200):
        body = json.dumps(value, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/":
            body = HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        try:
            places = [{"country": country, "city": city}
                      for country in client.list(ROOT) for city in client.list(f"{ROOT}/{country}")]
            if parsed.path == "/api/places":
                self.send_json(places)
                return
            query = parse_qs(parsed.query)
            country, city = query["country"][0], query["city"][0]
            if {"country": country, "city": city} not in places:
                self.send_json({"error": "Ville inconnue"}, 404)
                return
            base = f"{ROOT}/{country}/{city}"
            years = client.list(f"{base}/seasonal_profile_enriched") if client.status(
                f"{base}/seasonal_profile_enriched", strict=False) else []
            anomaly_root = f"{base}/anomalies"
            anomaly_files = [f"{anomaly_root}/{year}/{month}/anomalies.json"
                             for year in (client.list(anomaly_root) if client.status(anomaly_root, strict=False) else [])
                             for month in client.list(f"{anomaly_root}/{year}")]
            code_counts = Counter(entry["weather_code"]
                                  for place in places if place["country"] == country
                                  for entry in read_lines(f"{ROOT}/{country}/{place['city']}/weather_history_raw/history.jsonl")
                                  if entry.get("weather_code") is not None)
            comparison = []
            for place in places:
                if place["country"] != country:
                    continue
                profile_dir = f"{ROOT}/{country}/{place['city']}/seasonal_profile_enriched"
                available = client.list(profile_dir) if client.status(profile_dir, strict=False) else []
                if available:
                    rows = read_lines(f"{profile_dir}/{max(available)}/profile.json")
                    comparison.append({"ville": place["city"],
                                       "temperature_moyenne": round(sum(row["temp_mean"] for row in rows) / len(rows), 1),
                                       "vent_moyen": round(sum(row["wind_mean"] for row in rows) / len(rows), 1)})
            self.send_json({"history": read_lines(f"{base}/weather_history_raw/history.jsonl"),
                            "live": read_lines(f"{base}/alerts.json"),
                            "profile": read_lines(f"{base}/seasonal_profile_enriched/{max(years)}/profile.json") if years else [],
                            "records": read_lines(f"{base}/weather_records/records.json"),
                            "country_codes": [{"code": code, "nombre": number}
                                              for code, number in code_counts.most_common(8)],
                            "comparison": comparison,
                            "anomalies": [entry for path in anomaly_files for entry in read_lines(path)]})
        except Exception as error:
            self.send_json({"error": str(error)}, 500)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
