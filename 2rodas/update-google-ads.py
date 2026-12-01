"""
update-google-ads.py (2Rodas Club)
Busca o dia a dia das campanhas do 2Rodas Club na conta 587-995-2911 e grava 2rodas/google-ads-data.json.
Roda no repositório do Festival porque as credenciais da API do Google Ads já estão aqui (mesmo esquema da VOGE).
O painel de gestão do 2Rodas Club lê este arquivo pelo servidor (Apps Script). Só números de mídia, nenhum dado de pessoa.
"""
import json, os
from datetime import datetime, timedelta, timezone

from google.ads.googleads.client import GoogleAdsClient
from google.ads.googleads.errors import GoogleAdsException

BRT             = timezone(timedelta(hours=-3))
CUSTOMER_ID     = os.environ.get('RC_GOOGLE_CUSTOMER_ID', '5879952911').replace('-', '')
LOGINS          = [x for x in os.environ.get('RC_GOOGLE_LOGINS', '4736269396,5879952911').replace('-', '').split(',') if x]
SINCE           = os.environ.get('GOOGLE_ADS_SINCE', '2026-11-01')
FILTRO          = os.environ.get('RC_FILTRO', '2RODAS CLUB')   # as duas campanhas do camarote têm isso no nome
OUT_FILE        = 'google-ads-data.json'


def get_client(login):
    return GoogleAdsClient.load_from_dict({
        'developer_token':   os.environ['GOOGLE_ADS_DEVELOPER_TOKEN'],
        'client_id':         os.environ['GOOGLE_ADS_CLIENT_ID'],
        'client_secret':     os.environ['GOOGLE_ADS_CLIENT_SECRET'],
        'refresh_token':     os.environ['GOOGLE_ADS_REFRESH_TOKEN'],
        'login_customer_id': login,
        'use_proto_plus':    True,
    })


def fetch(client):
    svc = client.get_service('GoogleAdsService')
    until = datetime.now(BRT).strftime('%Y-%m-%d')
    query = f"""
        SELECT
            campaign.id, campaign.name, campaign.status, segments.date,
            metrics.impressions, metrics.clicks, metrics.cost_micros,
            metrics.conversions, metrics.conversions_value
        FROM campaign
        WHERE segments.date BETWEEN '{SINCE}' AND '{until}'
            AND campaign.status != 'REMOVED'
            AND campaign.name LIKE '%{FILTRO}%'
        ORDER BY segments.date ASC
    """
    por_dia, campanhas = {}, {}
    for batch in svc.search_stream(customer_id=CUSTOMER_ID, query=query):
        for row in batch.results:
            iso   = row.segments.date
            custo = row.metrics.cost_micros / 1_000_000
            d = por_dia.setdefault(iso, {'dataISO': iso, 'gasto': 0.0, 'impressoes': 0, 'cliques': 0,
                                         'conversoes': 0.0, 'valorConv': 0.0})
            d['gasto']      += custo
            d['impressoes'] += row.metrics.impressions
            d['cliques']    += row.metrics.clicks
            d['conversoes'] += row.metrics.conversions
            d['valorConv']  += row.metrics.conversions_value

            c = campanhas.setdefault(str(row.campaign.id), {'id': str(row.campaign.id), 'nome': row.campaign.name,
                                                             'status': row.campaign.status.name, 'gasto': 0.0,
                                                             'impressoes': 0, 'cliques': 0})
            c['gasto'] += custo; c['impressoes'] += row.metrics.impressions; c['cliques'] += row.metrics.clicks

    dias = []
    for d in sorted(por_dia.values(), key=lambda x: x['dataISO']):
        for k in ('gasto', 'conversoes', 'valorConv'):
            d[k] = round(d[k], 2)
        dias.append(d)
    for c in campanhas.values():
        c['gasto'] = round(c['gasto'], 2)

    return {
        'updated':   datetime.now(BRT).strftime('%d/%m/%Y %H:%M'),
        'account':   '2Rodas Club | ' + CUSTOMER_ID,
        'since':     SINCE,
        'filtro':    FILTRO,
        'campanhas': sorted(campanhas.values(), key=lambda c: -c['gasto']),
        'data':      dias,
    }


def main():
    erro = None
    for login in LOGINS:   # primeiro pelo MCC da Lime; se não der, acesso direto à conta
        try:
            out = fetch(get_client(login))
            break
        except GoogleAdsException as e:
            erro = e
            for err in e.failure.errors:
                print(f'Google Ads API (login {login}):', err.message)
    else:
        raise erro
    with open(OUT_FILE, 'w', encoding='utf-8') as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    tot = sum(d['gasto'] for d in out['data'])
    print(f"OK: {OUT_FILE}: {len(out['data'])} dias desde {SINCE}, R$ {tot:,.2f}, {len(out['campanhas'])} campanha(s)")


if __name__ == '__main__':
    main()
