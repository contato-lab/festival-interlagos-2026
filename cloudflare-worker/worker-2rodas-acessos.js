/**
 * Acessos do site 2rodasclub.com para o painel de gestão: quem está no site agora e de que estado vêm as visitas.
 *
 * O site avisa /v quando alguém abre uma página e a cada 45 segundos enquanto ela estiver aberta.
 * O estado e a cidade vêm da própria Cloudflare (localização aproximada da conexão).
 * NÃO grava IP, cookie, nome nem nada da pessoa (o IP só é usado na memória, por até 1 hora, para barrar abuso): fica só a soma por dia (estado, cidade, canal, hora e tipo de aparelho).
 * O código da visita é aleatório, some quando a aba fecha e só vive na memória por 2 minutos.
 *
 * O painel lê /acessos com a sessão dele. O Worker confere essa sessão no servidor do painel antes de responder.
 * Nenhuma chave fica aqui: este repositório é público.
 */
import { DurableObject } from 'cloudflare:workers';

const PAINEL = 'https://script.google.com/macros/s/AKfycbwDkKteJVq8lTRBd9ZE1NkHeqhgDBiXNEQ-QjF9sa6pwPqRV-FLnkFruDkT4xvZNBx0/exec?acao=painel';
const SITES = ['https://www.2rodasclub.com', 'https://2rodasclub.com'];
const PAGINAS = ['inicio', 'comprar', 'confirmacao', 'outra'];
const CANAIS = ['Instagram e Facebook', 'Google', 'Anúncio no Google', 'WhatsApp', 'E-mail', 'Direto', 'Outros sites'];
const VIVO_MS = 120000;
const ROBO = /bot|crawl|spider|slurp|preview|facebookexternalhit|headless|lighthouse|monitor|curl|wget|python|axios|node-fetch/i;

const sp = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Sao_Paulo', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', hourCycle: 'h23' });
function agoraSP() {
  const p = Object.fromEntries(sp.formatToParts(new Date()).map(x => [x.type, x.value]));
  return { dia: `${p.year}-${p.month}-${p.day}`, hora: p.hour };
}
const origemOk = (req, env) => { const o = req.headers.get('Origin') || ''; return SITES.includes(o) || (env.TESTE === '1' && /^http:\/\/localhost:\d+$/.test(o)) ? o : ''; };
const json = (o, status, origem) => new Response(JSON.stringify(o), { status: status || 200, headers: {
  'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': origem || SITES[0], 'Vary': 'Origin' } });

export default {
  async fetch(req, env) {
    const u = new URL(req.url), origem = origemOk(req, env);
    if (req.method !== 'POST' || !origem) return json({ ok: false }, 404);
    let b; try { const t = await req.text(); if (t.length > 600) throw 0; b = JSON.parse(t); } catch (e) { return json({ ok: false }, 400, origem); }
    const obj = env.ACESSOS.get(env.ACESSOS.idFromName('site'));
    if (u.pathname === '/v') {
      if (ROBO.test(req.headers.get('User-Agent') || 'bot') || !/^[a-z0-9]{8,24}$/.test(String(b.s))) return json({ ok: true }, 200, origem);
      const cf = req.cf || {}, br = cf.country === 'BR';
      await obj.visita({
        s: b.s, nova: b.n === 1, comprou: b.c === 1, ip: req.headers.get('CF-Connecting-IP') || '',
        p: PAGINAS.includes(b.p) ? b.p : 'outra', canal: CANAIS.includes(b.o) ? b.o : 'Direto', cel: b.m === 1,
        uf: br ? (/^[A-Z]{2}$/.test(cf.regionCode || '') ? cf.regionCode : '??') : 'EX',
        cidade: String(br ? (cf.city || '') : (cf.country || '')).slice(0, 60),
        lat: br ? Math.round((+cf.latitude || 0) * 10) / 10 : 0, lon: br ? Math.round((+cf.longitude || 0) * 10) / 10 : 0
      });
      return json({ ok: true }, 200, origem);
    }
    if (u.pathname === '/acessos') {
      const r = await obj.ler(String(b.sessao || ''), String(b.ini || ''), String(b.fim || ''), env.TESTE === '1');
      return json(r, 200, origem);
    }
    return json({ ok: false }, 404, origem);
  }
};

export class Acessos extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.sql.exec('CREATE TABLE IF NOT EXISTS soma (d TEXT, k TEXT, v TEXT, n INTEGER, PRIMARY KEY (d, k, v)) WITHOUT ROWID');
    this.vivos = new Map();   // código da visita -> onde está agora (só memória)
    this.sessoes = new Map(); // sessão do painel já conferida (hash) -> validade
    this.ips = new Map();     // trava contra abuso (só memória, zera a cada hora)
    this.horaIps = 0;
  }
  mais(d, k, v) { this.sql.exec('INSERT INTO soma (d, k, v, n) VALUES (?, ?, ?, 1) ON CONFLICT (d, k, v) DO UPDATE SET n = n + 1', d, k, v); }

  visita(x) {
    const t = Date.now(), h = Math.floor(t / 3600000);
    if (h !== this.horaIps) { this.ips.clear(); this.horaIps = h; }
    for (const [k, v] of this.vivos) if (t - v.t > VIVO_MS) this.vivos.delete(k);
    const a = this.vivos.get(x.s);
    if (!a && this.vivos.size > 5000) return;
    if (x.nova && !a) {
      const n = (this.ips.get(x.ip) || 0) + 1; this.ips.set(x.ip, n);
      if (n > 40) return;
      const { dia, hora } = agoraSP();
      this.mais(dia, 'total', ''); this.mais(dia, 'uf', x.uf); this.mais(dia, 'canal', x.canal); this.mais(dia, 'hora', hora);
      if (x.cidade) this.mais(dia, 'cidade', x.cidade + '|' + x.uf);
      if (x.cel) this.mais(dia, 'celular', '');
    }
    if (x.comprou && !(a && a.c)) this.mais(agoraSP().dia, 'compra', ''); // primeira vez que esta visita abriu a página de compra
    this.vivos.set(x.s, { t, c: x.comprou || !!(a && a.c), p: x.p, uf: x.uf, cidade: x.cidade, lat: x.lat, lon: x.lon });
  }

  /* 'ok', 'sair' (sessão não vale) ou 'erro' (o servidor do painel não respondeu) */
  async conferir(s) {
    if (!/^p[a-f0-9]{64}$/.test(s)) return 'sair';
    const b = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(s)), id = [...new Uint8Array(b)].map(x => x.toString(16)).join('');
    const t = Date.now();
    for (const [k, v] of this.sessoes) if (v < t) this.sessoes.delete(k);
    if (this.sessoes.has(id)) return 'ok';
    this.erros = (this.erros || []).filter(x => t - x < 600000);
    if (this.erros.length > 30) return 'erro';
    let res = 'erro';
    try { // operação que não existe: o servidor só responde "sair" quando a sessão não vale
      const r = await fetch(PAINEL, { method: 'POST', body: JSON.stringify({ op: 'conferir', sessao: s }) });
      const j = await r.json(); res = j.sair === true ? 'sair' : /desconhecida/i.test(String(j.erro || '')) ? 'ok' : 'erro';
    } catch (e) { console.error('conferir sessao: ' + e); }
    if (res === 'ok') this.sessoes.set(id, t + 600000); else this.erros.push(t);
    return res;
  }

  async ler(sessao, ini, fim, teste) {
    const c = teste ? 'ok' : await this.conferir(sessao);
    if (c !== 'ok') return c === 'sair' ? { ok: false, sair: true } : { ok: false, erro: 'servidor' };
    const t = Date.now(), vivos = [...this.vivos.values()].filter(v => t - v.t <= VIVO_MS), onde = {}, paginas = {};
    for (const v of vivos) {
      const k = v.cidade + '|' + v.uf; onde[k] = onde[k] || { cidade: v.cidade, uf: v.uf, lat: v.lat, lon: v.lon, n: 0 }; onde[k].n++;
      paginas[v.p] = (paginas[v.p] || 0) + 1;
    }
    const iso = /^\d{4}-\d{2}-\d{2}$/; if (!iso.test(ini)) ini = '2026-01-01'; if (!iso.test(fim)) fim = '2099-12-31';
    const p = { total: 0, compra: 0, celular: 0, uf: {}, cidade: [], canal: {}, hora: {} };
    for (const r of this.sql.exec("SELECT k, v, SUM(n) AS n FROM soma WHERE d BETWEEN ? AND ? AND k != 'cidade' GROUP BY k, v", ini, fim)) {
      if (r.v === '') p[r.k] = r.n; else p[r.k][r.v] = r.n;
    }
    for (const r of this.sql.exec("SELECT v, SUM(n) AS n FROM soma WHERE d BETWEEN ? AND ? AND k = 'cidade' GROUP BY v ORDER BY n DESC LIMIT 8", ini, fim)) p.cidade.push([r.v, r.n]);
    const d0 = [...this.sql.exec("SELECT MIN(d) AS d FROM soma")][0];
    return { ok: true, em: t, agora: vivos.length, paginas, onde: Object.values(onde).sort((a, b) => b.n - a.n).slice(0, 40), periodo: p, desde: (d0 && d0.d) || '' };
  }
}
