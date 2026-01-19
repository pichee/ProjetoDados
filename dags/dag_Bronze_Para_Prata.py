from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import json
import os
import glob
from pandas import json_normalize

BASE_PATH = "/opt/datalake"
PRATA_PATH = os.path.join(BASE_PATH, "Prata")
BRONZE_PATH = os.path.join(BASE_PATH, "Bronze")

def BronzeParaPrata(**context):
    bronze = glob.glob(BRONZE_PATH + "/**/*.json", recursive=True) ## Pegar arquivos da pasta
    silver = glob.glob(PRATA_PATH + "/**/*.parquet", recursive=True) ## Pegar arquivos da pasta

    nomes_silver = []

    for caminho in silver:
        nome = os.path.basename(caminho)
        nomes_silver.append(nome)

    pendentes = []

    
    for caminho in bronze:
        nome = os.path.basename(caminho)
        if nome not in nomes_silver:
            pendentes.append(caminho)

    for arquivo in pendentes:
        df = pd.read_json(arquivo)  

        snippet_flat = json_normalize(df['snippet'])
        contentDetails_flat = json_normalize(df['contentDetails'])
        status_flat = json_normalize(df['status'])
        statistics_flat = json_normalize(df['statistics'])
        topicDetails_flat = json_normalize(df['topicDetails'])
        df = df.drop(['snippet','contentDetails','status','statistics','topicDetails'],axis=1)
        df = pd.concat([df,snippet_flat,contentDetails_flat,statistics_flat,topicDetails_flat,status_flat],axis=1)
        df = df.drop([
            'kind','etag','liveStreamingDetails','liveBroadcastContent',
            'thumbnails.default.width','thumbnails.default.height','thumbnails.default.url',
            'thumbnails.high.url','thumbnails.high.width','thumbnails.high.height',
            'thumbnails.standard.url','thumbnails.standard.width','thumbnails.standard.height',
            'thumbnails.medium.width','thumbnails.medium.height','thumbnails.maxres.url',
            'thumbnails.maxres.width','thumbnails.maxres.height','localized.title','localized.description',
            'projection','regionRestriction.blocked','regionRestriction.allowed','uploadStatus',
            'privacyStatus','embeddable','publicStatsViewable','dimension','definition','caption',
            'licensedContent','favoriteCount'
        ], axis=1, errors='ignore')

        linguagem = ['pt-BR','pt-PT','pt','pt-PT','br']
        df = df[(df['defaultLanguage'].isin(linguagem)) | (df['defaultAudioLanguage'].isin(linguagem))]

        #Transformações:

        import isodate
        import numpy as np

        df['duration'] = df['duration'].apply(lambda x:int((isodate.parse_duration(x).total_seconds())))
        df['duration'] = round(df['duration'] / 60,2)


        df['publishedAt'] = pd.to_datetime(df['publishedAt'], utc=True)

        df['ano'] = df['publishedAt'].dt.year
        df['mes'] = df['publishedAt'].dt.month
        df['dia'] = df['publishedAt'].dt.day
        df['data'] = df['publishedAt'].dt.date
        df['trimestre'] = df['publishedAt'].dt.quarter
        df['dia_semana'] = df['publishedAt'].dt.day_name()
        df['semana_ano'] = df['publishedAt'].dt.isocalendar().week


        df['likeCount'] = df['likeCount'].astype(int)
        df['viewCount'] = df['viewCount'].astype(int)
        df['commentCount'] = df['commentCount'].astype(int)

        df['quantas_views_para_um_like'] = np.where(df['likeCount']>0, df['viewCount'] // df['likeCount'], 0)
        df['quantas_views_para_um_comentario'] = np.where(df['commentCount']>0, df['viewCount'] // df['commentCount'], 0)

        df['views_por_minuto'] = np.where(df['duration']>0, df['viewCount'] // df['duration'], 0)
        df['likes_por_minuto'] =  np.where(df['duration']>0, df['likeCount'] // df['duration'], 0)
        df['comments_por_minuto'] = np.where(df['duration']>0, df['commentCount'] // df['duration'] ,0)

        df = df.replace(np.inf,0)
        df = df.drop_duplicates('id')

        now = pd.Timestamp.now()
        file_path = f"{PRATA_PATH}/{now.year}/{now.month}/{now.day}/"
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        nome = os.path.basename(arquivo).replace(".json", ".parquet")
        df.to_parquet(os.path.join(file_path, nome))

with DAG(
    dag_id="youtube_Bronze_Para_Prata",
    start_date=datetime(2026, 1, 16),
    schedule_interval="5 0 * * *",# 00:5
    catchup=False # Sem isso, ele tentaria rodar para todas as datas desde o start_date.
) as dag:

    task_extrair = PythonOperator(
        task_id="Primeira_Limpeza",
        python_callable=BronzeParaPrata
    )


