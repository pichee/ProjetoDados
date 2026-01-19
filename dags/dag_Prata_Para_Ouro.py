from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import os
import glob

BASE_PATH = "/opt/datalake"
PRATA_PATH = os.path.join(BASE_PATH, "Prata")
OURO_PATH = os.path.join(BASE_PATH, "Ouro")
TAGS_PATH = os.path.join(OURO_PATH, "tags")
PALAVRA_PATH = os.path.join(OURO_PATH, "palavra")

def Prata_Para_Ouro(**context):
    silver_files = glob.glob(PRATA_PATH + "/**/*.parquet", recursive=True)

    os.makedirs(TAGS_PATH, exist_ok=True)
    os.makedirs(PALAVRA_PATH, exist_ok=True)

    ouro_tags_file = os.path.join(TAGS_PATH, "tags.parquet")
    ouro_palavras_file = os.path.join(PALAVRA_PATH, "palavras.parquet")
    ouro_info = os.path.join(OURO_PATH, "ouro.parquet")

    lista_tags = []
    lista_palavras = []
    lista_info = []
    conectivos = {"e", "ou", "do", "da", "de", "dos", "das","um", "uma", "o", "a", "os", "as", "-", "|", "na", "no"}

    for arquivo in silver_files:
        df = pd.read_parquet(arquivo)
        lista_info.append(df)
        if 'tags' in df.columns:
            df_tags = df[['id', 'tags']].explode('tags')
            df_tags.columns = ['id_video', 'tag']
            df_tags = df_tags.dropna()
            lista_tags.append(df_tags)
        if 'title' in df.columns:
            palavras = df[['id', 'title']].copy()
            palavras.columns = ['id_video', 'palavra']
            palavras['palavra'] = palavras['palavra'].str.lower().str.split()
            palavras = palavras.explode('palavra')
            palavras = palavras[~palavras['palavra'].isin(conectivos)]
            palavras = palavras.dropna()
            lista_palavras.append(palavras)

    if lista_tags:
        df_tags_final = pd.concat(lista_tags, ignore_index=True).drop_duplicates()

        if os.path.exists(ouro_tags_file):
            antigo = pd.read_parquet(ouro_tags_file)
            df_tags_final = pd.concat([antigo, df_tags_final], ignore_index=True).drop_duplicates()

        df_tags_final.to_parquet(ouro_tags_file, index=False)


    if lista_palavras:
        df_palavras_final = pd.concat(lista_palavras, ignore_index=True).drop_duplicates()

        if os.path.exists(ouro_palavras_file):
            antigo = pd.read_parquet(ouro_palavras_file)
            df_palavras_final = pd.concat([antigo, df_palavras_final], ignore_index=True).drop_duplicates()

        df_palavras_final.to_parquet(ouro_palavras_file, index=False)

    if lista_info:
        df_info_final = pd.concat(lista_info, ignore_index=True).drop_duplicates()

        if os.path.exists(ouro_info):
            antigo = pd.read_parquet(ouro_info)
            df_info_final = pd.concat([antigo, df_info_final], ignore_index=True).drop_duplicates()

        df_info_final.to_parquet(ouro_info, index=False)



with DAG(
    dag_id="Prata_Para_Ouro",
    start_date=datetime(2026, 1, 16),
    schedule_interval="10 0 * * *",
    catchup=False
) as dag:

    prata_para_ouro = PythonOperator(
        task_id="Prata_Para_Ouro_Task",
        python_callable=Prata_Para_Ouro
    )
