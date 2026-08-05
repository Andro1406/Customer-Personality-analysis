'''
=================================================
Program ini dibuat untuk melakukan automatisasi pengambilan data dari PostgreSQL kemudian melakukan data cleaning lalu di load ke ElasticSearch 
Dataset yang dipakai adalah dataset customer personality analysis
=================================================
'''

import pandas as pd
import datetime as dt
from datetime import timedelta
from sqlalchemy import create_engine
from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from elasticsearch import Elasticsearch


default_args= {
    'owner': 'andro',
    'start_date': dt.datetime(2024, 11, 1)-timedelta(hours=7),
    'retries': 1,
    'retry_delay': dt.timedelta(minutes=5)
}
 
with DAG(
    'DAG', 
    description='consist of 3 task: extract from postgresql,data cleaning,post to elasticsearch',
    schedule_interval='10,20,30 2 * * 6',
    default_args=default_args, 
    catchup=True) as dag:

    start = EmptyOperator(task_id='start') #penanda jalan

    @task()
    def extract_to_db():
        '''
        Fungsi ini ditujukan untuk mengambil data dari postgresql ke file csv agar dapat dilakukan data cleaning
        Parameters:
        url: string - lokasi PostgreSQL
        database: string - nama database dimana data disimpan
        table: string - nama table dimana data disimpan
        conn : melakukan koneksi ke database di postgresql
        pd.read_sql: simpan data ke suatu variable
        to_csv : simpan ke file csv

        Return:
        file csv berisi dataset 
        

        Contoh penggunaan:
        extract_to_db()
        '''

        database = "airflow"
        username = "airflow"
        password = "airflow"
        host = "postgres"

        postgres_url = f"postgresql+psycopg2://{username}:{password}@{host}/{database}"

        engine = create_engine(postgres_url)
        conn = engine.connect()

        df=pd.read_sql('SELECT * FROM table_m3',conn)
        df.to_csv('/opt/airflow/data/data_raw_1.csv',index=False)
        print("Success INSERT")
 

    @task()
    def preprocess_data():
        '''
        Fungsi ini ditujukan untuk melakukan preprocess data sebelum di load ke elasticSearch seperti data cleaning

        Parameters:
        pd.read_csv : load dataset csv ke variable df
        to_csv : simpan ke file csv       
        drop_duplicates :hapus column duplicate
        df.columns.str.lower() : lowercase nama column
        drop(column=['']) : hapus nama column
        fillna:isi column yang memiliki missing value
        astype: ubah tipe data 
        df[df['nama column']+ conditions]: slice dataframe berdasarkan suatu kondisi dari value column tersebut
        str.replace(): ubah string

        Return
        file csv berisi data set yang sudah siap preprocess or data clean 

        Contoh penggunaan:
        preprocess_data()
        '''
        df = pd.read_csv('/opt/airflow/data/data_raw_1.csv')
        
        # Remove duplicates if any
        df.drop_duplicates(inplace=True)

        # Lowercase all columns name
        df.columns=df.columns.str.lower()

        #remove columns that have one unique value only (no pattern could be found hence it's useless)
        df.drop(columns=['z_revenue','z_costcontact'],inplace=True)

        # Handle missing values (fill with the mean)
        df.fillna(df.mean(numeric_only=True), inplace=True)

        # Convert data types
        df.income=df.income.astype(int)
        
        #handling values that doesnt make sense or has the same meaning
        df=df[df['year_birth']>1910] 
        df=df[df['income']<660000]  # 1 value sangat jauh berbeda ; ad kemungkinan salah output dan dapat mengganggu analisis sehingga di drop
        df=df[df['marital_status']!='YOLO'] #drop value that doesnt make sense to the context of 'Marital_status'
        df=df[df['marital_status']!='Absurd']
        df=df[df['marital_status']!='Alone'] 
        df['education']=df['education'].str.replace("2n Cycle","Master") # 2n Cycle is the same with Master degree based on some articles
        
        #Save clean data to csv
        print("Preprocessed data is Success")
        print(df.head())
        df.to_csv('/opt/airflow/data/data_clean.csv', index=False)

    @task()
    def load_to_elastic():
        '''
        Fungsi ini ditujukan untuk melakukan preprocess data sebelum di load ke elasticSearch seperti data cleaning

        Parameters:
        pd.read_csv : load dataset csv ke variable df

        Return
        load dataset ke Elasticsearch dengan index milestone3

        Contoh penggunaan:
        load_to_elastic()
        '''        
        es = Elasticsearch("http://elasticsearch:9200") 
        print(es.ping())
        df=pd.read_csv('/opt/airflow/data/data_clean.csv')
        for i,r in df.iterrows():
            res=es.index(index="milestone3",body=r.to_json(),id=i)
            print(res)

    end=EmptyOperator(task_id='end')

    start >> extract_to_db() >> preprocess_data() >> load_to_elastic() >> end
