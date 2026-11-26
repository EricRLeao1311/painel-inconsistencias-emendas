"""Calcula as inconsistências da Central das Emendas (base 23/11/2026).

Entradas (convertidas para Parquet a partir dos CSVs em Atualizar_emendas/out):
  emendas.parquet  <- emendinhas231126.csv   (grão: emenda, arquivo único do Portal)
  docs.parquet     <- emendasgeral231126.csv (grão: documento NE/NS/OB...)
Saídas (CSV, em ./saida):
  verificacoes.csv, agregado.csv, casos.csv, totais.csv
"""
import os, sys
import duckdb

# Uso: python inconsistencias.py <pasta_de_trabalho> [emendinhas.csv documentos.csv]
W = (sys.argv[1] if len(sys.argv) > 1 else ".").replace("\\", "/")
OUT = os.path.join(W, "saida")
os.makedirs(OUT, exist_ok=True)
con = duckdb.connect()
con.execute("SET threads=8; SET preserve_insertion_order=false")
x = con.execute
if len(sys.argv) > 3:  # converte os CSVs novos para Parquet
    emd, docs = (p.replace("\\", "/") for p in sys.argv[2:4])
    x(f"COPY (SELECT * FROM read_csv('{emd}', header=true, all_varchar=true)) TO '{W}/emendas.parquet' (FORMAT parquet)")
    x(f"COPY (SELECT * FROM read_csv('{docs}', header=true, all_varchar=true, max_line_size=10000000)) TO '{W}/docs.parquet' (FORMAT parquet)")

TIPO = """CASE {c}
  WHEN 'EMENDA INDIVIDUAL - TRANSFERENCIAS COM FINALIDADE DEFINIDA' THEN 'Individual – finalidade definida'
  WHEN 'EMENDA INDIVIDUAL - TRANSFERENCIAS ESPECIAIS' THEN 'Individual – transferência especial'
  WHEN 'EMENDA DE BANCADA' THEN 'Bancada'
  WHEN 'EMENDA DE COMISSAO' THEN 'Comissão'
  WHEN 'EMENDA DE RELATOR' THEN 'Relator'
  ELSE coalesce({c}, 'Sem informação') END"""

UFMAP = {"11": "RO", "12": "AC", "13": "AM", "14": "RR", "15": "PA", "16": "AP", "17": "TO", "21": "MA", "22": "PI",
         "23": "CE", "24": "RN", "25": "PB", "26": "PE", "27": "AL", "28": "SE", "29": "BA", "31": "MG", "32": "ES",
         "33": "RJ", "35": "SP", "41": "PR", "42": "SC", "43": "RS", "50": "MS", "51": "MT", "52": "GO", "53": "DF"}
uf_case = "CASE substr(cod_uf_ibge,1,2) " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in UFMAP.items()) + \
          " ELSE CASE WHEN uf='MULTIPLO' THEN 'Múltiplas' ELSE 'Sem UF' END END"

def si(c):
    return f"(nullif(trim({c}),'') IS NULL OR upper(trim({c})) IN ('S/I','-1','-8','-9','-11','-3'))"

x(f"""CREATE TABLE e AS SELECT codigo_emenda, ano::INT ano, {TIPO.format(c='tipo_emenda')} tipo, {uf_case} uf,
  tipo_emenda tipo_raw, nome_autor, local_gasto, municipio, cod_municipio_ibge, nome_funcao, nome_subfuncao, acao_orcamentaria,
  try_cast(valor_empenhado AS DOUBLE) emp, try_cast(valor_liquido AS DOUBLE) liq, try_cast(valor_pago AS DOUBLE) pago,
  try_cast(valor_rap_inscritos AS DOUBLE) rapi, try_cast(valor_rap_cancelados AS DOUBLE) rapc, try_cast(valor_rap_pagos AS DOUBLE) rapp
  FROM '{W}/emendas.parquet'""")
x(f"""CREATE TABLE d AS SELECT documento, fase, data_movimento, codigo_emenda, ano::INT ano, {TIPO.format(c='tipo_emenda')} tipo,
  CASE WHEN uf_local_gasto IN ('-1','S/I') OR uf_local_gasto IS NULL THEN 'Sem UF' ELSE uf_local_gasto END uf,
  try_cast(valor_empenhado AS DOUBLE) emp, try_cast(valor_pago AS DOUBLE) pago,
  nome_autor, cnpj_cpf_favorecido, nome_favorecido, uf_favorecido, ug, orgao, municipio_gasto, plano_orcamentario,
  nome_funcao, nome_subfuncao, acao_orcamentaria, elemento_despesa, apoiadores, municipio_favorecido, ibge_municipio_recurso
  FROM '{W}/docs.parquet'""")

# documentos agregados por emenda
x("""CREATE TABLE dg AS SELECT codigo_emenda, sum(emp) demp, sum(pago) dpago, count(DISTINCT documento) ndoc,
  count(DISTINCT tipo) ntipos, any_value(tipo) dtipo,
  min(data_movimento) FILTER (WHERE fase = 'EMPENHO') prim_emp, min(data_movimento) FILTER (WHERE fase = 'PAGAMENTO') prim_pag
  FROM d WHERE codigo_emenda <> 'S/I' GROUP BY 1""")
x("CREATE TABLE j AS SELECT e.*, dg.* EXCLUDE (codigo_emenda) FROM e LEFT JOIN dg USING (codigo_emenda) WHERE e.codigo_emenda <> 'S/I'")

# classificação de cada documento/emenda em divergência de categoria
x("""CREATE TABLE catdiff AS SELECT e.codigo_emenda,
  bool_or(d.nome_funcao <> e.nome_funcao AND 'MULTIPLO' NOT IN (d.nome_funcao, e.nome_funcao)) f,
  bool_or(d.nome_subfuncao <> e.nome_subfuncao AND 'MULTIPLO' NOT IN (d.nome_subfuncao, e.nome_subfuncao)) sf,
  bool_or(d.acao_orcamentaria <> e.acao_orcamentaria AND 'MULTIPLO' NOT IN (d.acao_orcamentaria, e.acao_orcamentaria)) ac,
  bool_or(d.tipo <> e.tipo) tp, any_value(d.tipo) FILTER (WHERE d.tipo <> e.tipo) tipo_doc
  FROM e JOIN d USING (codigo_emenda) WHERE e.codigo_emenda <> 'S/I' GROUP BY 1""")

# duplicidades exatas na base de documentos
x("""CREATE TABLE dup AS SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY documento, data_movimento, fase, emp, pago,
  codigo_emenda, cnpj_cpf_favorecido, ug, elemento_despesa, apoiadores, municipio_favorecido, ibge_municipio_recurso, nome_funcao,
  acao_orcamentaria, plano_orcamentario) rn FROM d) WHERE rn > 1""")

# CNPJ com dígito verificador inválido
def cnpj_ok(s):
    if len(s) != 14 or not s.isdigit() or len(set(s)) == 1:
        return False
    def dv(base, w):
        r = sum(int(a) * b for a, b in zip(base, w)) % 11
        return "0" if r < 2 else str(11 - r)
    w1 = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
    d1 = dv(s[:12], w1)
    d2 = dv(s[:12] + d1, [6] + w1)
    return s[12:] == d1 + d2
cnpjs = [r[0] for r in x("SELECT DISTINCT cnpj_cpf_favorecido FROM d WHERE length(cnpj_cpf_favorecido)=14 AND regexp_full_match(cnpj_cpf_favorecido,'[0-9]{14}')").fetchall()]
bad = [c for c in cnpjs if not cnpj_ok(c)]
x("CREATE TABLE cnpj_bad (c VARCHAR)")
if bad:
    x("INSERT INTO cnpj_bad SELECT unnest(?)", [bad])
print(f"CNPJs distintos: {len(cnpjs):,}  inválidos: {len(bad):,}")

# ---------------------------------------------------------------------------
# Cada verificação: (id, categoria, grão, nome, descrição, rótulo do valor, SQL)
# O SQL devolve: ano, tipo, uf, chave, autor, detalhe, valor_a, valor_b, valor (valor = R$ afetado)
# ---------------------------------------------------------------------------
TOL = 1.0
EM = "ano, tipo, uf, nome_funcao funcao, codigo_emenda emenda, codigo_emenda chave, nome_autor autor"
DOC = "ano, tipo, uf, nome_funcao funcao, codigo_emenda emenda, documento chave, nome_autor autor"
checks = [
 ("C01", "Emendas × Documentos", "Emenda", "Empenhado da emenda diferente da soma dos empenhos",
  "Valor empenhado no arquivo de emendas não bate com a soma do empenhado nos documentos da mesma emenda (tolerância R$ 1).",
  "Diferença absoluta",
  f"SELECT {EM}, 'Emenda ' || ndoc || ' docs' detalhe, emp a, demp b, abs(emp-demp) v FROM j WHERE demp IS NOT NULL AND abs(emp-demp) > {TOL}"),
 ("C02", "Emendas × Documentos", "Emenda", "Pago da emenda diferente da soma dos pagamentos",
  "Pago + RAP pago no arquivo de emendas não bate com a soma do pago nos documentos (OB, GP, DF...) da emenda.",
  "Diferença absoluta",
  f"SELECT {EM}, 'Pago+RAP vs docs' detalhe, pago+rapp a, dpago b, abs(pago+rapp-dpago) v FROM j WHERE demp IS NOT NULL AND abs(pago+rapp-dpago) > {TOL}"),
 ("C03", "Emendas × Documentos", "Emenda", "Emenda sem nenhum documento",
  "Código de emenda presente no arquivo de emendas que não aparece em nenhum documento.",
  "Empenhado da emenda",
  f"SELECT {EM}, 'Sem documentos' detalhe, emp a, NULL::DOUBLE b, emp v FROM j WHERE demp IS NULL"),
 ("C04", "Emendas × Documentos", "Documento", "Documento ligado a emenda inexistente",
  "Documento cujo código de emenda não existe no arquivo de emendas.",
  "Empenhado + pago do documento",
  f"SELECT {DOC}, 'Emenda ' || codigo_emenda detalhe, emp a, pago b, emp+pago v FROM d WHERE codigo_emenda <> 'S/I' AND codigo_emenda NOT IN (SELECT codigo_emenda FROM e)"),
 ("C05", "Emendas × Documentos", "Emenda", "Tipo de emenda diferente entre as bases",
  "O tipo de emenda nos documentos é diferente do tipo informado no arquivo de emendas.",
  "Empenhado da emenda",
  f"SELECT {EM}, 'Docs: ' || c.tipo_doc detalhe, emp a, demp b, emp v FROM j JOIN catdiff c USING (codigo_emenda) WHERE c.tp"),
 ("C06", "Emendas × Documentos", "Emenda", "Função, subfunção ou ação diferente entre as bases",
  "Algum documento da emenda tem função, subfunção ou ação orçamentária diferente da emenda (desconsiderando o valor MULTIPLO).",
  "Empenhado da emenda",
  f"""SELECT {EM}, concat_ws(', ', CASE WHEN c.f THEN 'função' END, CASE WHEN c.sf THEN 'subfunção' END, CASE WHEN c.ac THEN 'ação' END) detalhe,
      emp a, demp b, emp v FROM j JOIN catdiff c USING (codigo_emenda) WHERE c.f OR c.sf OR c.ac"""),
 ("C07", "Emendas × Documentos", "Emenda", "Documentos somam múltiplo exato do empenhado",
  "A soma do empenhado nos documentos é exatamente 2, 3 ou mais vezes o empenhado da emenda: sinal de documentos repetidos.",
  "Excesso nos documentos",
  f"SELECT {EM}, round(demp/emp)::INT || 'x o empenhado' detalhe, emp a, demp b, demp-emp v FROM j WHERE emp > 0 AND demp/emp >= 1.99 AND abs(demp/emp - round(demp/emp)) < 0.001"),
 ("V01", "Valores", "Emenda", "Pago maior que empenhado",
  "No arquivo de emendas, o valor pago do exercício é maior que o empenhado.",
  "Excesso pago",
  f"SELECT {EM}, 'Pago > empenhado' detalhe, emp a, pago b, pago-emp v FROM e WHERE pago > emp + {TOL}"),
 ("V02", "Valores", "Emenda", "Pago + RAP pago maior que empenhado",
  "Pago no exercício somado ao RAP pago supera o valor empenhado da emenda.",
  "Excesso pago",
  f"SELECT {EM}, 'Pago+RAP > empenhado' detalhe, emp a, pago+rapp b, pago+rapp-emp v FROM e WHERE pago + rapp > emp + {TOL}"),
 ("V03", "Valores", "Emenda", "Liquidado maior que empenhado",
  "Valor liquidado maior que o empenhado na mesma emenda.",
  "Excesso liquidado",
  f"SELECT {EM}, 'Liquidado > empenhado' detalhe, emp a, liq b, liq-emp v FROM e WHERE liq > emp + {TOL}"),
 ("V04", "Valores", "Emenda", "Pago maior que liquidado",
  "Valor pago no exercício maior que o liquidado.",
  "Excesso pago",
  f"SELECT {EM}, 'Pago > liquidado' detalhe, liq a, pago b, pago-liq v FROM e WHERE pago > liq + {TOL}"),
 ("V05", "Valores", "Emenda", "Valor negativo na emenda",
  "Empenhado, liquidado, pago ou RAP com valor negativo no arquivo de emendas.",
  "Soma dos negativos",
  f"""SELECT {EM}, 'Negativo' detalhe, emp a, pago b,
      -(least(emp,0)+least(liq,0)+least(pago,0)+least(rapp,0)+least(rapi,0)) v FROM e WHERE least(emp,liq,pago,rapp,rapi) < 0"""),
 ("V06", "Valores", "Emenda", "Emenda com empenhado zero",
  "Emenda registrada com valor empenhado igual a zero.",
  "Pago + RAP pago",
  f"SELECT {EM}, 'Empenhado = 0' detalhe, emp a, pago+rapp b, pago+rapp v FROM e WHERE coalesce(emp,0) = 0"),
 ("V07", "Valores", "Emenda", "Documentos pagam mais que empenham",
  "Somando os documentos da emenda, o pago supera o empenhado.",
  "Excesso pago",
  f"SELECT {EM}, ndoc || ' docs' detalhe, demp a, dpago b, dpago-demp v FROM j WHERE dpago > demp + {TOL}"),
 ("V08", "Valores", "Documento", "Pagamento com valor negativo",
  "Documento da fase de pagamento com valor pago negativo (estorno sem identificação).",
  "Valor negativo",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, -pago v FROM d WHERE pago < 0"),
 ("V09", "Valores", "Documento", "Empenho com valor zero",
  "Nota de empenho registrada com valor empenhado igual a zero.",
  "—",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, 0::DOUBLE v FROM d WHERE fase = 'EMPENHO' AND coalesce(emp,0) = 0"),
 ("V10", "Valores", "Documento", "Documento com valor acima de R$ 1 bilhão",
  "Um único documento com empenhado ou pago acima de R$ 1 bi: valor atípico que merece conferência.",
  "Empenhado + pago",
  f"SELECT {DOC}, 'Emenda ' || codigo_emenda detalhe, emp a, pago b, emp+pago v FROM d WHERE emp > 1e9 OR pago > 1e9"),
 ("S01", "Sem informação", "Emenda", "Emenda sem código (S/I)",
  "Linha do arquivo de emendas sem código de emenda; não dá para ligar aos documentos.",
  "Empenhado",
  f"SELECT {EM}, local_gasto detalhe, emp a, pago b, emp v FROM e WHERE codigo_emenda = 'S/I'"),
 ("S02", "Sem informação", "Emenda", "Emenda sem autor",
  "Nome do autor sem informação no arquivo de emendas.",
  "Empenhado",
  f"SELECT {EM}, local_gasto detalhe, emp a, pago b, emp v FROM e WHERE {si('nome_autor')}"),
 ("S03", "Sem informação", "Emenda", "Emenda sem município",
  "Município ou código IBGE sem informação (inclui gastos nacionais e por UF).",
  "Empenhado",
  f"SELECT {EM}, local_gasto detalhe, emp a, pago b, emp v FROM e WHERE {si('municipio')} OR {si('cod_municipio_ibge')}"),
 ("S04", "Sem informação", "Emenda", "Emenda sem UF",
  "UF sem informação no arquivo de emendas.",
  "Empenhado",
  f"SELECT {EM}, local_gasto detalhe, emp a, pago b, emp v FROM e WHERE uf = 'Sem UF'"),
 ("S05", "Sem informação", "Documento", "Documento sem código de emenda",
  "Documento sem código de emenda (S/I); fica fora de qualquer cruzamento.",
  "Empenhado + pago",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, emp+pago v FROM d WHERE codigo_emenda = 'S/I'"),
 ("S06", "Sem informação", "Documento", "Documento sem autor",
  "Nome do autor sem informação no documento.",
  "Empenhado + pago",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, emp+pago v FROM d WHERE {si('nome_autor')}"),
 ("S07", "Sem informação", "Documento", "Documento sem favorecido identificado",
  "CPF/CNPJ do favorecido ausente ou com código de sem informação (-1, -11, -8, -3).",
  "Empenhado + pago",
  f"SELECT {DOC}, cnpj_cpf_favorecido detalhe, emp a, pago b, emp+pago v FROM d WHERE {si('cnpj_cpf_favorecido')} OR {si('nome_favorecido')}"),
 ("S08", "Sem informação", "Documento", "Documento sem UF do favorecido",
  "UF do favorecido vazia ou com código de sem informação.",
  "Empenhado + pago",
  f"SELECT {DOC}, coalesce(uf_favorecido,'vazio') detalhe, emp a, pago b, emp+pago v FROM d WHERE {si('uf_favorecido')}"),
 ("S09", "Sem informação", "Documento", "Documento sem UF do local de gasto",
  "UF do local de gasto sem informação (-1) no documento.",
  "Empenhado + pago",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, emp+pago v FROM d WHERE uf = 'Sem UF'"),
 ("S10", "Sem informação", "Documento", "Documento sem município de gasto",
  "Município de gasto sem informação no documento.",
  "Empenhado + pago",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, emp+pago v FROM d WHERE {si('municipio_gasto')}"),
 ("S11", "Sem informação", "Documento", "Documento sem plano orçamentário",
  "Plano orçamentário sem informação no documento.",
  "Empenhado + pago",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, emp+pago v FROM d WHERE {si('plano_orcamentario')}"),
 ("S12", "Sem informação", "Documento", "Documento sem órgão ou UG",
  "Órgão ou unidade gestora vazios no documento.",
  "Empenhado + pago",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, emp+pago v FROM d WHERE nullif(trim(ug),'') IS NULL OR nullif(trim(orgao),'') IS NULL"),
 ("S13", "Sem informação", "Documento", "Documento com classificação MULTIPLO",
  "Função, subfunção ou ação orçamentária do documento preenchida como MULTIPLO, sem a classificação real.",
  "Empenhado + pago",
  f"SELECT {DOC}, concat_ws('/', nome_funcao, nome_subfuncao) detalhe, emp a, pago b, emp+pago v FROM d WHERE 'MULTIPLO' IN (nome_funcao, nome_subfuncao, acao_orcamentaria)"),
 ("S14", "Sem informação", "Documento", "Liquidação sem valor",
  "Documentos da fase de liquidação vêm com empenhado e pago zerados; a base de documentos não traz o valor liquidado.",
  "—",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, 0::DOUBLE v FROM d WHERE fase = 'LIQUIDACAO' AND coalesce(emp,0) = 0 AND coalesce(pago,0) = 0"),
 ("K01", "Coerência", "Emenda", "Autor incompatível com o tipo de emenda",
  "Ex.: emenda de comissão com autor Relator Geral, emenda individual com autor bancada ou comissão.",
  "Empenhado",
  f"""SELECT {EM}, tipo_raw detalhe, emp a, pago b, emp v FROM e WHERE nome_autor <> 'S/I' AND (
     (tipo = 'Comissão' AND nome_autor NOT LIKE 'COM%') OR (tipo = 'Bancada' AND nome_autor NOT LIKE 'BANCADA%')
     OR (tipo = 'Relator' AND nome_autor NOT LIKE 'RELATOR%')
     OR (tipo LIKE 'Individual%' AND (nome_autor LIKE 'BANCADA%' OR nome_autor LIKE 'COM.%' OR nome_autor LIKE 'COMISSAO%' OR nome_autor LIKE 'RELATOR%')))"""),
 ("K02", "Coerência", "Emenda", "Pagamento antes do primeiro empenho",
  "A data do primeiro pagamento da emenda é anterior à data do primeiro empenho nos documentos.",
  "Pago nos documentos",
  f"SELECT {EM}, 'Pag. ' || prim_pag || ' / Emp. ' || prim_emp detalhe, demp a, dpago b, dpago v FROM j WHERE prim_pag < prim_emp"),
 ("K03", "Coerência", "Documento", "Data do movimento fora do ano do documento",
  "O número do documento indica um ano (ex.: 2020NE...), mas a data do movimento é de outro ano.",
  "Empenhado + pago",
  f"SELECT {DOC}, 'Data ' || data_movimento detalhe, emp a, pago b, emp+pago v FROM d WHERE year(try_cast(data_movimento AS DATE))::VARCHAR <> substr(documento, 12, 4)"),
 ("D01", "Duplicidade e formato", "Documento", "Linha de documento duplicada",
  "Cópias idênticas da mesma linha de documento (mesmo documento, data, fase, valores, emenda e favorecido).",
  "Valor em duplicidade",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, emp+pago v FROM dup"),
 ("D02", "Duplicidade e formato", "Documento", "Documento com mais de uma fase",
  "O mesmo número de documento aparece em fases diferentes (empenho, liquidação, pagamento).",
  "Empenhado + pago",
  f"SELECT {DOC}, fase detalhe, emp a, pago b, emp+pago v FROM d WHERE documento IN (SELECT documento FROM d GROUP BY 1 HAVING count(DISTINCT fase) > 1)"),
 ("D04", "Duplicidade e formato", "Documento", "Favorecido identificado por código de UG",
  "Campo CPF/CNPJ preenchido com código de unidade gestora (6 dígitos) em vez de CPF ou CNPJ.",
  "Empenhado + pago",
  f"SELECT {DOC}, cnpj_cpf_favorecido detalhe, emp a, pago b, emp+pago v FROM d WHERE regexp_full_match(cnpj_cpf_favorecido, '[0-9]{{6}}')"),
]

meta, aggs, cases = [], [], []
x("CREATE TABLE flags (verificacao VARCHAR, emenda VARCHAR)")
for i, (cid, cat, grao, nome, desc, rot, sql) in enumerate(checks, 1):
    x(f"CREATE OR REPLACE TEMP TABLE t AS {sql}")
    n, v = x("SELECT count(*), coalesce(sum(v),0) FROM t").fetchone()
    print(f"{cid} {nome[:55]:55s} {n:>10,}  R$ {v/1e9:10.3f} bi")
    meta.append((cid, i, cat, grao, nome, desc, rot))
    aggs.append(f"SELECT '{cid}' verificacao, ano, tipo, uf, funcao, autor, count(*)::BIGINT ocorrencias, round(coalesce(sum(v),0),2) valor FROM t GROUP BY ALL")
    x(f"INSERT INTO flags SELECT DISTINCT '{cid}', emenda FROM t WHERE emenda <> 'S/I'")
    x(f"CREATE OR REPLACE TABLE agg_{cid} AS {aggs[-1]}")
    x(f"""CREATE OR REPLACE TABLE cas_{cid} AS SELECT '{cid}' verificacao, ano, tipo, uf, funcao, chave, autor, detalhe,
          round(a,2) valor_a, round(b,2) valor_b, round(v,2) valor
          FROM (SELECT *, row_number() OVER (PARTITION BY ano ORDER BY abs(coalesce(v,0)) DESC, chave) rn FROM t) WHERE rn <= 50""")

x("CREATE TABLE meta (verificacao VARCHAR, ordem INT, categoria VARCHAR, grao VARCHAR, nome VARCHAR, descricao VARCHAR, valor_significa VARCHAR)")
x("INSERT INTO meta VALUES " + ",".join(["(?,?,?,?,?,?,?)"] * len(meta)), [c for m in meta for c in m])
x(f"COPY meta TO '{OUT}/verificacoes.csv' (HEADER)")
x(f"CREATE TABLE ag AS {' UNION ALL '.join(f'SELECT * FROM agg_{m[0]}' for m in meta)}")
x(f"COPY ({' UNION ALL '.join(f'SELECT * FROM cas_{m[0]}' for m in meta)} ORDER BY 1,2) TO '{OUT}/casos.csv' (HEADER)")
x(f"""CREATE TABLE tt AS
  SELECT 'Emendas' base, ano, tipo, uf, nome_funcao funcao, nome_autor autor, count(*)::BIGINT registros, round(sum(emp),2) empenhado, round(sum(pago+rapp),2) pago FROM e GROUP BY ALL
  UNION ALL
  SELECT 'Documentos' base, ano, tipo, uf, nome_funcao, nome_autor, count(*)::BIGINT, round(sum(emp),2), round(sum(pago),2) FROM d GROUP BY ALL
  """)
# sobreposição: quantas emendas têm os dois problemas, por ano e tipo da emenda
x(f"""COPY (SELECT a.verificacao a, b.verificacao b, e.ano, e.tipo, count(DISTINCT a.emenda)::BIGINT emendas
  FROM flags a JOIN flags b USING (emenda) JOIN e ON e.codigo_emenda = a.emenda GROUP BY ALL ORDER BY 1,2,3,4) TO '{OUT}/sobreposicao.csv' (HEADER)""")

# ---------------------------------------------------------------------------
# Compacta agregado e totais: tipo, UF, função e autor viram códigos (dicionario.csv)
# ---------------------------------------------------------------------------
x("CREATE TABLE dic (campo VARCHAR, id INT, valor VARCHAR)")
for campo in ("tipo", "uf", "funcao", "autor"):
    x(f"""INSERT INTO dic SELECT '{campo}', (row_number() OVER (ORDER BY v))::INT - 1, v FROM (
          SELECT DISTINCT coalesce({campo}, 'S/I') v FROM ag UNION SELECT DISTINCT coalesce({campo}, 'S/I') FROM tt)""")
def enc(tbl, extra_sel, cols_out, path):
    joins = " ".join(f"JOIN dic d_{c} ON d_{c}.campo = '{c}' AND d_{c}.valor = coalesce({tbl}.{c}, 'S/I')" for c in ("tipo", "uf", "funcao", "autor"))
    x(f"""COPY (SELECT {extra_sel}, {tbl}.ano, d_tipo.id t, d_uf.id u, d_funcao.id f, d_autor.id a, {cols_out}
          FROM {tbl} {joins} ORDER BY 1, 2) TO '{path}' (HEADER)""")
enc("ag", "ag.verificacao v", "ag.ocorrencias::BIGINT n, round(ag.valor::DOUBLE)::BIGINT valor", f"{OUT}/agregado.csv")
enc("tt", "CASE tt.base WHEN 'Emendas' THEN 'E' ELSE 'D' END b", "tt.registros::BIGINT n, round(tt.empenhado::DOUBLE)::BIGINT emp, round(tt.pago::DOUBLE)::BIGINT pago", f"{OUT}/totais.csv")
x(f"COPY (SELECT * FROM dic ORDER BY campo, id) TO '{OUT}/dicionario.csv' (HEADER)")
for f in sorted(os.listdir(OUT)):
    print(f, os.path.getsize(os.path.join(OUT, f)))
