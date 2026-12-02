/**
 * Mídia do painel de gestão do 2Rodas Club (camarote da Duas Rodas no MotoGP Brasil 2027).
 *
 * Por que Worker e não robô do GitHub: o agendamento do GitHub Actions atrasa horas ou nem roda
 * (em 02/12/2026 os robôs de 10 em 10 minutos ficaram mais de 15 horas sem rodar).
 * Aqui o servidor do painel (Apps Script) pede /midia.json a cada 1 minuto; o Worker busca na Meta e no Google
 * e guarda por 45 segundos. Cada fonte (Meta, pixel, Google) falha sozinha: se uma cair, entrega a última
 * resposta boa dela, marcada como "velho", e as outras seguem atualizadas.
 *
 * Só números de mídia (gasto, impressões, cliques e eventos do pixel por dia). Nenhum dado de pessoa.
 * Chaves ficam só nos secrets, cadastradas pelo deploy-2rodas-worker.yml. Este repositório é público.
 */
const META_ACCT    = 'act_2044706169171045';   // Duas Rodas, conta da temporada 2026/27 (conta inteira, como no dashboard antigo)
const META_SINCE   = '2026-10-01';             // início das vendas da temporada
const PIXEL_ID     = '584624378945680';        // [DR] REVISTA DUAS RODAS
const PIXEL_DIAS   = 35;                       // funil: últimos 35 dias (a API entrega uma semana por chamada)
const PIXEL_INICIO = '2026-11-26';             // o pixel entrou no site do camarote nesta data
const GOOGLE_CONTA = '5879952911';             // 587-995-2911
const GOOGLE_LOGINS = ['4736269396', '5879952911'];   // primeiro pelo MCC da Lime; se não der, acesso direto
const GOOGLE_SINCE = '2026-11-01';
const GOOGLE_FILTRO = '2RODAS CLUB';           // as campanhas do camarote têm isso no nome
const GRAPH        = 'https://graph.facebook.com/v20.0';
const GOOGLE_API   = 'https://googleads.googleapis.com/v26';

const CACHE_TTL = 45;                 // segundos
const STALE_TTL = 7 * 24 * 60 * 60;   // 7 dias, reserva para quando a API falhar
const CACHE_VER = 'v1';

const agoraBRT = () => new Date(Date.now() - 3 * 3600 * 1000).toISOString();   // só para ler data e hora
const hojeBRT  = () => agoraBRT().slice(0, 10);
function carimbo() {
  const s = agoraBRT();
  return `${s.slice(8, 10)}/${s.slice(5, 7)}/${s.slice(0, 4)} ${s.slice(11, 16)}`;
}
const dinheiro = v => Math.round(Number(v || 0) * 100) / 100;

async function falha(origem, r) {
  const txt = (await r.text()).slice(0, 300);
  console.error(origem, r.status, txt);
  let msg = '';
  try { const j = JSON.parse(txt); msg = (j.error && (j.error.message || j.error.status)) || ''; } catch (e) {}
  throw new Error(`${origem} HTTP ${r.status}${msg ? ': ' + String(msg).slice(0, 140) : ''}`);
}

/* ── META: conta inteira, dia a dia ── */
async function graphTudo(url, origem) {
  const linhas = [];
  while (url) {
    const r = await fetch(url);
    if (!r.ok) await falha(origem, r);
    const j = await r.json();
    linhas.push(...(j.data || []));
    url = j.paging && j.paging.next;
  }
  return linhas;
}
function acao(actions, tipo) {
  const a = (actions || []).find(x => x.action_type === tipo);
  return a ? Math.trunc(Number(a.value)) : 0;
}
async function gerarMeta(env) {
  const q = new URLSearchParams({
    fields: 'date_start,spend,impressions,clicks,actions', level: 'account', time_increment: '1', limit: '500',
    time_range: JSON.stringify({ since: META_SINCE, until: hojeBRT() }), access_token: env.META_TOKEN,
  });
  const linhas = await graphTudo(`${GRAPH}/${META_ACCT}/insights?${q}`, 'Meta');
  return {
    updated: carimbo(), conta: 'Duas Rodas | ' + META_ACCT,
    data: linhas.map(d => ({
      dataISO: d.date_start, gasto: dinheiro(d.spend), impressoes: Number(d.impressions || 0),
      cliques: Number(d.clicks || 0), lpViews: acao(d.actions, 'landing_page_view'),
    })),
  };
}

/* ── PIXEL: funil do site inteiro (não só quem veio de anúncio) ── */
const EVENTOS = { ViewContent: 'viewContent', AddToCart: 'addToCart', InitiateCheckout: 'initiateCheckout' };
async function gerarPixel(env) {
  const fim = Math.floor(Date.now() / 1000);
  const inicioMin = Math.floor(Date.parse(PIXEL_INICIO + 'T03:00:00Z') / 1000);   // meia-noite de Brasília
  let t = Math.max(inicioMin, fim - PIXEL_DIAS * 86400);
  const dias = {}, passo = 7 * 86400, pedidos = [];
  for (; t < fim; t += passo) {
    const q = new URLSearchParams({ aggregation: 'event', start_time: String(t), end_time: String(Math.min(fim, t + passo)), access_token: env.META_TOKEN });
    pedidos.push(graphTudo(`${GRAPH}/${PIXEL_ID}/stats?${q}`, 'Pixel'));
  }
  for (const blocos of await Promise.all(pedidos)) {
    for (const bloco of blocos) {
      const ms = Date.parse(String(bloco.start_time || '').slice(0, 19) + 'Z');
      if (isNaN(ms)) continue;
      const dia = new Date(ms - 3 * 3600 * 1000).toISOString().slice(0, 10);   // hora em UTC → dia de Brasília
      for (const item of bloco.data || []) {
        const chave = EVENTOS[item.value];
        if (!chave) continue;
        const d = dias[dia] || (dias[dia] = { dataISO: dia, viewContent: 0, addToCart: 0, initiateCheckout: 0 });
        d[chave] += Number(item.count || 0);
      }
    }
  }
  return { updated: carimbo(), data: Object.values(dias).sort((a, b) => (a.dataISO < b.dataISO ? -1 : 1)) };
}

/* ── GOOGLE: campanhas do camarote, dia a dia ── */
async function tokenGoogle(env) {
  const oauth = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grant_type: 'refresh_token', client_id: env.GOOGLE_ADS_CLIENT_ID,
      client_secret: env.GOOGLE_ADS_CLIENT_SECRET, refresh_token: env.GOOGLE_ADS_REFRESH_TOKEN,
    }),
  });
  if (!oauth.ok) await falha('Google OAuth', oauth);
  return (await oauth.json()).access_token;
}
async function gerarGoogle(env) {
  const access_token = await tokenGoogle(env);
  const query = `SELECT campaign.id, campaign.name, campaign.status, segments.date,
      metrics.impressions, metrics.clicks, metrics.cost_micros, metrics.conversions, metrics.conversions_value
    FROM campaign
    WHERE segments.date BETWEEN '${GOOGLE_SINCE}' AND '${hojeBRT()}' AND campaign.status != 'REMOVED'
      AND campaign.name LIKE '%${GOOGLE_FILTRO}%'
    ORDER BY segments.date ASC`;
  let lotes = null, erro = null;
  for (const login of GOOGLE_LOGINS) {
    const r = await fetch(`${GOOGLE_API}/customers/${GOOGLE_CONTA}/googleAds:searchStream`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${access_token}`, 'developer-token': env.GOOGLE_ADS_DEVELOPER_TOKEN,
        'login-customer-id': login, 'Content-Type': 'application/json',
      },
      body: JSON.stringify({ query }),
    });
    if (r.ok) { lotes = await r.json(); break; }
    erro = `Google Ads HTTP ${r.status}`;
    console.error('Google Ads login', login, r.status, (await r.text()).slice(0, 300));
  }
  if (!lotes) throw new Error(erro || 'Google Ads sem resposta');
  const porDia = {}, campanhas = {};
  for (const row of (lotes || []).flatMap(l => l.results || [])) {
    const iso = row.segments.date, m = row.metrics || {}, c0 = row.campaign;
    const custo = Number(m.costMicros || 0) / 1e6;
    const d = porDia[iso] || (porDia[iso] = { dataISO: iso, gasto: 0, impressoes: 0, cliques: 0, conversoes: 0, valorConv: 0 });
    d.gasto += custo; d.impressoes += Number(m.impressions || 0); d.cliques += Number(m.clicks || 0);
    d.conversoes += Number(m.conversions || 0); d.valorConv += Number(m.conversionsValue || 0);
    const c = campanhas[c0.id] || (campanhas[c0.id] = { id: c0.id, nome: c0.name, status: c0.status, gasto: 0, cliques: 0 });
    c.gasto += custo; c.cliques += Number(m.clicks || 0);
  }
  return {
    updated: carimbo(), conta: '2Rodas Club | ' + GOOGLE_CONTA, filtro: GOOGLE_FILTRO,
    campanhas: Object.values(campanhas).map(c => ({ ...c, gasto: dinheiro(c.gasto) })).sort((a, b) => b.gasto - a.gasto),
    data: Object.values(porDia).sort((a, b) => (a.dataISO < b.dataISO ? -1 : 1))
      .map(d => ({ ...d, gasto: dinheiro(d.gasto), conversoes: dinheiro(d.conversoes), valorConv: dinheiro(d.valorConv) })),
  };
}

/* ── cada fonte com a sua reserva ── */
const guardar = (corpo, ttl) => new Response(corpo, { headers: { 'Content-Type': 'application/json', 'Cache-Control': `public, max-age=${ttl}` } });
async function comReserva(nome, gerar, env, ctx, origin) {
  const cache = caches.default;
  const nova  = new Request(`${origin}/_parte/${nome}?v=novo-${CACHE_VER}`);
  const velha = new Request(`${origin}/_parte/${nome}?v=reserva-${CACHE_VER}`);
  const achou = await cache.match(nova);
  if (achou) return { ...(await achou.json()), ok: true };
  try {
    const dados = await gerar(env), corpo = JSON.stringify(dados);
    ctx.waitUntil(cache.put(nova, guardar(corpo, CACHE_TTL)));
    ctx.waitUntil(cache.put(velha, guardar(corpo, STALE_TTL)));
    return { ...dados, ok: true };
  } catch (e) {
    console.error(nome, e.message);
    const reserva = await cache.match(velha);
    if (reserva) return { ...(await reserva.json()), ok: false, velho: true, erro: String(e.message).slice(0, 200) };
    return { ok: false, data: [], erro: String(e.message).slice(0, 200) };
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method !== 'GET' || url.pathname !== '/midia.json') return new Response('Not found', { status: 404 });
    const [meta, pixel, google] = await Promise.all([
      comReserva('meta', gerarMeta, env, ctx, url.origin),
      comReserva('pixel', gerarPixel, env, ctx, url.origin),
      comReserva('google', gerarGoogle, env, ctx, url.origin),
    ]);
    return new Response(JSON.stringify({ updated: carimbo(), meta, pixel, google }), {
      headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex' },
    });
  },
};
