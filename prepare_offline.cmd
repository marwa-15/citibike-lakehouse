@echo off
REM Telecharge UNE FOIS, depuis votre PC (qui a internet), les bibliotheques Python
REM des conteneurs spark (Python 3.8) et mlflow (Python 3.11) dans data\wheels.
REM Les conteneurs les installent ensuite sans acces a internet.
REM Usage : prepare_offline.cmd   (avec le .venv active)

echo [1/2] Bibliotheques du conteneur spark (Great Expectations, MLflow, psycopg2)...
pip download --no-deps -r docker\requirements-spark-py38.txt --only-binary=:all: ^
  --platform manylinux2014_x86_64 --platform manylinux_2_17_x86_64 ^
  --platform manylinux1_x86_64 --platform manylinux_2_5_x86_64 --platform any ^
  --python-version 38 --implementation cp --abi cp38 -d data\wheels\spark38
if errorlevel 1 goto erreur
copy /Y docker\requirements-spark-py38.txt data\wheels\spark38\requirements-py38.txt >nul

echo [2/2] Bibliotheques du conteneur mlflow (serveur MLflow 2.16.2)...
pip download "mlflow==2.16.2" "sqlalchemy>=2.0,<2.1" --only-binary=:all: ^
  --platform manylinux2014_x86_64 --platform manylinux_2_17_x86_64 ^
  --platform manylinux_2_28_x86_64 --platform any ^
  --python-version 311 -d data\wheels\mlflow
if errorlevel 1 goto erreur

echo Termine. Lancez maintenant : docker compose up -d
goto :eof

:erreur
echo ERREUR pendant le telechargement : copiez le message ci-dessus.
