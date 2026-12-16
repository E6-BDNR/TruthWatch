# Dashboard y reporte de la Etapa 5. Python 3.11: el driver de Cassandra todavía usa asyncore.
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# Sin privilegios; HOME escribible para la caché de Streamlit
RUN useradd --create-home --uid 1000 tw
USER tw
EXPOSE 8501
CMD ["streamlit", "run", "app.py"]
