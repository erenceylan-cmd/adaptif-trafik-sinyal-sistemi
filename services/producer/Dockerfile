FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
 && python -c "import sumo, os; print('SUMO_HOME =', sumo.SUMO_HOME)" \
 && sumo --version | head -1

COPY . .
