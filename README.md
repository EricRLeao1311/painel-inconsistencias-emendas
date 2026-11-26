# Painel de Inconsistências — Central das Emendas

Painel estático (GitHub Pages) com as inconsistências encontradas nas bases abertas de emendas parlamentares do Portal da Transparência (CGU), base de 23/11/2026.

- **Base de emendas**: arquivo único de Emendas Parlamentares (uma linha por emenda).
- **Base de documentos**: documentos de empenho, liquidação e pagamento das emendas.

São 37 verificações em cinco grupos: cruzamento Emendas × Documentos, Valores, Sem informação, Coerência e Duplicidade e formato.
Filtros: Ano, Tipo de Emenda, UF, Autor, Função, Tipo de Problema e Verificação. Inclui uma matriz de calor (recolhível) com a sobreposição de problemas por emenda.

## Estrutura

- `index.html`: o painel (d3 via cdnjs; lê os CSVs de `data/`).
- `data/`: resultados agregados (`agregado.csv`), maiores casos (`casos.csv`), totais das bases (`totais.csv`), lista de verificações (`verificacoes.csv`), sobreposição por emenda (`sobreposicao.csv`) e o dicionário dos códigos de tipo, UF, função e autor (`dicionario.csv`).
- `scripts/inconsistencias.py`: calcula tudo com DuckDB a partir dos CSVs brutos.
- `scripts/build_site.py`: monta o `index.html` a partir de `painel_index.html` + `shell_standalone.html`.

## Atualizar com uma nova base

```
python scripts/inconsistencias.py <pasta_trabalho> <emendinhas.csv> <emendasgeral.csv>
# copie <pasta_trabalho>/saida/*.csv para a pasta saida/ ao lado do build_site.py e rode:
python scripts/build_site.py .
```
