"""Monta a versão do painel para o GitHub Pages.

Uso: python build_site.py <pasta_do_repo>
Junta painel_index.html (a página do painel) com shell_standalone.html e copia os CSVs de saida/ para <repo>/data/.
"""
import os, re, shutil, sys

HERE = os.path.dirname(os.path.abspath(__file__))
repo = sys.argv[1]
page = open(os.path.join(HERE, "painel_index.html"), encoding="utf8").read()
page = re.sub(r'<meta name="dash-[^"]+"[^>]*>\s*', "", page)
scripts = "\n".join(re.findall(r"<script>.*?</script>", page, re.S))
body = re.sub(r"<script>.*?</script>\s*", "", page, flags=re.S)
shell = open(os.path.join(HERE, "shell_standalone.html"), encoding="utf8").read()
html = shell.replace("<!--PAGE-->", body).replace("<!--SCRIPTS-->", scripts)
os.makedirs(os.path.join(repo, "data"), exist_ok=True)
open(os.path.join(repo, "index.html"), "w", encoding="utf8", newline="\n").write(html)
for f in ("verificacoes.csv", "agregado.csv", "casos.csv", "totais.csv", "dicionario.csv", "sobreposicao.csv"):
    shutil.copy(os.path.join(HERE, "saida", f), os.path.join(repo, "data", f))
print("ok:", os.path.join(repo, "index.html"), len(html))
