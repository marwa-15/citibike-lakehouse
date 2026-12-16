@echo off
REM Telecharge UNE FOIS, depuis votre PC (qui a internet), les bibliotheques Python
REM necessaires aux conteneurs spark et mlflow. Les conteneurs les installent ensuite
REM sans acces a internet (utile quand le reseau bloque le DNS des conteneurs).
REM Usage : prepare_offline.cmd   (avec le .venv active)

echo Detection de la version de Python du conteneur spark...
set PYV=
for /f "tokens=2,3 delims=. " %%a in ('docker exec spark python3 -V') do set PYV=%%a%%b
if "%PYV%"=="" (
  echo Impossible de lire la version de Python du conteneur spark. Est-il demarre ? docker compose ps spark
  goto erreur
)
echo Python du conteneur spark : %PYV%

echo.
echo [1/2] Bibliotheques pour le conteneur spark (Great Expectations + client MLflow)...
pip download "great_expectations>=1.0,<2" "mlflow-skinny>=2.10,<3" --only-binary=:all: --platform manylinux2014_x86_64 --platform manylinux_2_17_x86_64 --platform manylinux_2_28_x86_64 --platform any --python-version %PYV% -d data\wheels\spark
if errorlevel 1 goto erreur

echo.
echo [2/2] Bibliotheques pour le conteneur mlflow (serveur MLflow, Python 3.11)...
pip download "mlflow==2.16.2" --only-binary=:all: --platform manylinux2014_x86_64 --platform manylinux_2_17_x86_64 --platform manylinux_2_28_x86_64 --platform any --python-version 311 -d data\wheels\mlflow
if errorlevel 1 goto erreur

echo.
echo Termine. Lancez maintenant : docker compose up -d --force-recreate spark mlflow
goto :eof

:erreur
echo.
echo ERREUR pendant le telechargement : copiez le message ci-dessus et envoyez-le.
