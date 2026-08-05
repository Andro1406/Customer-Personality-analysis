# Judul Project
Customer Personality Analysis
## Repository Outline
```
1. README.md - Penjelasan gambaran umum project
2.DAG.py - file python berisi DAG yang menjalankan task dalam airflow
3.GX.ipynb - Notebook yang berisi mengenai data validasi atau great expectation
4.ddl.txt - File txt yang berisi syntax DDL dan DML untuk membuat table dan memasukkan dataset ke table di postgreSQL
5.DAG_graph.jpg - gambar yang menunjukkan alur graph DAG yang berhasil bekerja
6.conceptual.txt -File ini berisi jawaban conceptual problem.
7.data_clean.csv - File ini merupakan dataset yang sudah di preprocess /clean dataset
8.data_raw.csv - File ini merupakan dataset original sebelum di process
9. images/ - berisi gambar hasil plot visualisasi
```
## Problem Background
`Customer personality analysis membantu perusahaan memahami karakteristik dan perilaku pelanggan dari berbagai segmen. Analysis ini penting untuk meningkatkan efektivitas promosi dan strategy marketing.`

## Project Output
`Hasil output berupa dashboard visualisasi di kibana yang memiliki dataset yang dilakukan automatisasi untuk input,preprocess dan load ke elasticsearch`

## Data
`Dataset diambil dari kaggle berjudul customer personality analysis, didalam dataset terdapat beberapa column yang memiliki value yang kurang masuk akal seperti column marital status, education,dll. Dataset memiliki jumlah column total 29 yang kemudian akan didrop 2 column yang memiliki value yang sama semua.`

## Method
`digunakan airflow untuk melakukan scheduling dan melakukan task berupa load data dari postgresql, cleaning data,dan load to elasticsearch.Dilakukan validasi dengan great expectation terhadap data yang sudah di clean dan terakhir data elasticsearch akan digunakan untuk membuat plot visualisasi di kibana`

## Stacks
`digunakan python,postgresql,pandas,elasticsearch(terdapat kibana juga),great expectation, python notebook,serta airflow`

## Reference
` (https://www.kaggle.com/datasets/imakash3011/customer-personality-analysis/data) - link source dataset`