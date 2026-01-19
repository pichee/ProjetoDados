from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from dotenv import load_dotenv
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
import pandas as pd
import json
import os

BASE_PATH = "/opt/datalake"
BRONZE_PATH = os.path.join(BASE_PATH, "Bronze")

def extrair_dados(maximoPaginas = 10, **context):
    load_dotenv('/opt/airflow/.env')
    API_KEY = os.getenv("API_KEY")
    if not API_KEY:
        raise ValueError("API_KEY não encontrada no .env")

    youtube = build("youtube", "v3", developerKey=API_KEY)
    region_code = "BR"
    dados = []

    try:
        request = youtube.videos().list(
            part="snippet,statistics,contentDetails,status,topicDetails,liveStreamingDetails",
            chart="mostPopular",
            regionCode=region_code,
            maxResults=50
        )
        
        paginas_totais = 0

        while request and paginas_totais < maximoPaginas:
            response = request.execute()  

            for item in response.get("items", []):
                video_data = {}
                for key in item:
                    video_data[key] = item[key]
                dados.append(video_data)  

            paginas_totais += 1 
            request = youtube.videos().list_next(request, response)

        now = pd.Timestamp.now()
        file_path = f"{BRONZE_PATH}/{now.year}/{now.month}/{now.day}/videos_em_alta_{now.strftime('%H%M%S')}.json"
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(dados, f, ensure_ascii=False, indent=2)

        return dados

    except HttpError as e:
        print(f"Erro ao buscar vídeos em alta: {e}")
        return []


with DAG(
    dag_id="youtube_bronze",
    start_date=datetime(2026, 1, 16),
    schedule_interval="@daily",
    catchup=False
) as dag:

    task_extrair = PythonOperator(
        task_id="extrair_videos",
        python_callable=extrair_dados
    )
