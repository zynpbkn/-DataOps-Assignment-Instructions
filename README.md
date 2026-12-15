# DataOps Ödevi: Git ve Airflow ile Otomatik Veri Hattı

`dirty_store_transactions.csv` dosyasını RustFS (S3 uyumlu nesne depolama) üzerinden okuyup Pandas ile temizleyen ve PostgreSQL `traindb.public.clean_data_transactions` tablosuna yazan bir veri hattı. Kod **Git** ile yönetilir, **Airflow Git DAG bundle** ile `main` dalından otomatik alınır ve **Airflow** ile çalıştırılır. Kod dosyaları konteynerlere elle kopyalanmaz.

## Mimari

```text
VS Code (laptop) --> GitHub: zynpbkn/dataops-store-transactions --> Airflow 3.4.0
 git commit/push     dallar: main, dev                              Git DAG bundle: main dalının dags/ klasörü
                                                                          |
                                                                          v
                                                         spark_client (SSHOperator ile Pandas uygulaması)
                                                              |                          |
                                                      RustFS (S3) okur            PostgreSQL yazar
                                                      dataops-bronze/raw          traindb.public.clean_data_transactions
```

## Repo yapısı

```text
.
├── dags/
│   └── store_transactions_dag.py       # Airflow DAG dosyası
├── dataops_demo/
│   └── clean_store_transactions.py     # Pandas temizleme uygulaması
├── .gitignore
└── README.md
```

## Ortam

| Servis | Adres |
|---|---|
| Airflow UI | https://localhost:8080 (self-signed sertifika) |
| RustFS API / Console | http://localhost:9000 / http://localhost:9001 |
| PostgreSQL | host: `postgres`, port: 5432 |
| spark_client | SSH, host: `spark_client`, port: 22 |

Airflow ortamı ayrı bir klasörde (`de15_week14`) çalışır. Kod reposu ayrıdır, çünkü ortam klasöründeki `.env`, sertifikalar ve CSV dosyası GitHub'a gönderilmemelidir.

## Adım 1: Ortam kurulumu

HTTPS sertifikaları ve CA bundle oluşturuldu, `.env` dosyasına `AIRFLOW_UID` ve `AIRFLOW_FERNET_KEY` yazıldı, ardından ortam başlatıldı:
 
### HTTPS (TLS) sertifikaları

Airflow 3 API sunucusu doğrudan TLS destekler. Port 8080 olarak kalır, şema `https` olur. Sertifika `docker compose up` çalıştırılmadan **önce** oluşturulur:

```bash
mkdir -p ./config/certs
openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
  -keyout ./config/certs/airflow.key \
  -out    ./config/certs/airflow.crt \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,DNS:airflow-apiserver,IP:127.0.0.1"
chmod 644 ./config/certs/airflow.crt
chmod 640 ./config/certs/airflow.key
```

Konteynerlerin güvendiği CA bundle oluşturulur: Airflow imajındaki genel CA sertifikaları ile kendi imzaladığımız sertifika birleştirilir. Yalnızca `airflow.crt` kullanılırsa görevler `github.com` gibi genel sitelere bağlanırken `curl: (60) SSL certificate problem` hatası verir.

```bash
docker run --rm --entrypoint cat apache/airflow:3.4.0 /etc/ssl/certs/ca-certificates.crt > ./config/certs/ca-bundle.crt
cat ./config/certs/airflow.crt >> ./config/certs/ca-bundle.crt
chmod 644 ./config/certs/ca-bundle.crt
```

`docker-compose.yaml` içinde bu dosyalar şu ortam değişkenleriyle kullanılır:

```yaml
AIRFLOW__API__SSL_CERT: /opt/airflow/config/certs/airflow.crt
AIRFLOW__API__SSL_KEY: /opt/airflow/config/certs/airflow.key
AIRFLOW__CORE__EXECUTION_API_SERVER_URL: 'https://airflow-apiserver:8080/execution/'
REQUESTS_CA_BUNDLE: /opt/airflow/config/certs/ca-bundle.crt
SSL_CERT_FILE: /opt/airflow/config/certs/ca-bundle.crt
```

| Dosya | Görevi |
|---|---|
| `airflow.key` | Sertifikanın özel anahtarı. Gizlidir. |
| `airflow.crt` | Self-signed sertifika. API sunucusu HTTPS için bunu kullanır. |
| `ca-bundle.crt` | Genel CA'lar + `airflow.crt`. Konteynerler bu dosyaya güvenir. |

Self-signed sertifika kullanıldığı için tarayıcı "Not secure" uyarısı gösterir, bu beklenen bir durumdur. `.key` ve `.crt` dosyaları ile `config/` klasörü `.gitignore` içindedir ve repoya gönderilmez.

Fernet anahtarı (`AIRFLOW_FERNET_KEY`), Airflow bağlantılarındaki parolaları (GitHub token, SSH parolası) metadata veritabanında şifrelemek için kullanılır. `.env` dosyasına yazılır, repoya girmez:

```bash
openssl rand -base64 32 | tr '+/' '-_'
```


```bash
docker compose up --build -d
docker compose ps
```


![ortam-kurulumu](image.png)

## Adım 2: GitHub reposu ve erişim

GitHub'da **private** bir repo oluşturuldu: `dataops-store-transactions`.

![github-repo](image-2.png)

Airflow'un private repoyu klonlayabilmesi için GitHub'da, yalnızca bu repoya erişimi olan bir **fine-grained personal access token (PAT)** üretildi. Token yalnızca Airflow bağlantısında (`github_conn`) saklanır, repoya yazılmaz.
### GitHub token (PAT)

Repo private olduğu için Airflow'un dag-processor bileşeni repoyu token olmadan klonlayamaz (`fatal: could not read Username for 'https://github.com'` hatası). Bu yüzden bir **fine-grained personal access token** üretildi:

1. GitHub → **Settings → Developer Settings → Personal access tokens → Fine-grained tokens → Generate new token**
2. Token adı: `de15-dataops-demo`
3. **Repository access:** yalnızca `dataops-store-transactions` reposu (**Only select repositories**)
4. **Permissions:** Repository permissions altında **Contents: Read-only** (repoyu klonlamak için yeterlidir)
5. Üretilen token yalnızca bir kez gösterilir. Hemen kopyalanıp Airflow bağlantısına yazılır.

Token'ın süresi **21 Aralık 2026**'da dolar. Süre dolunca Airflow repoyu çekemez ve yeni commit'ler görünmez. Yenisi üretilip `github_conn` bağlantısındaki Password alanı güncellenmelidir.

Token **repoya yazılmaz**, ekran görüntüsü olarak da paylaşılmaz. Yalnızca Airflow bağlantısında saklanır ve Fernet anahtarıyla şifrelenir.

`github_conn` bağlantısı:

| Alan | Değer |
|---|---|
| Connection ID | `github_conn` |
| Connection Type | Git |
| Host | `https://github.com/zynpbkn/dataops-store-transactions.git` |
| Login | `zynpbkn` |
| Password | GitHub PAT |

Airflow'da **Admin → Connections** altında `github_conn` (tip: Git) bağlantısı oluşturuldu. Host alanı repo adresini gösterir:

![github-conn](image-3.png)

`docker-compose.yaml` içindeki Git DAG bundle ayarında `repo_url` kendi repoma yönlendirildi:

```json
{"name": "erkan_github_repo",
 "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
 "kwargs": {"tracking_ref": "main", "git_conn_id": "github_conn",
            "repo_url": "https://github.com/zynpbkn/dataops-store-transactions.git",
            "subdir": "dags", "refresh_interval": 30}}
```

- `tracking_ref: main`: Airflow yalnızca `main` dalını izler.
- `subdir: dags`: Yalnızca `dags/` klasöründeki dosyalar DAG olarak okunur.
- `refresh_interval: 30`: Yeni commit'ler 30 saniyede bir kontrol edilir.

## Adım 3: Veri setini RustFS'e yükleme


```bash
[train@ZeynepBAKAN de15_week14]$ curl -L -o dirty_store_transactions.csv \
>   https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv
  % Total    % Received % Xferd  Average Speed   Time    Time     Time  Current
                                 Dload  Upload   Total   Spent    Left  Speed
100 2548k  100 2548k    0     0  51722      0  0:00:50  0:00:50 --:--:-- 78101
```

RustFS Console'da `dataops-bronze` bucket'ı oluşturuldu ve dosya `raw/dirty_store_transactions.csv` nesnesi olarak yüklendi. Veri repoya konmaz, `.gitignore` içinde `*.csv` vardır.

![rustfs-bucket](image-4.png)

## Adım 4: Hedef veritabanı ve tablo

Compose'taki `postgres` servisinde `traindb` hazır gelmediği için oluşturuldu:

```bash
[train@ZeynepBAKAN de15_week14]$ docker compose exec postgres psql -U airflow
psql (16.16 (Debian 16.16-1.pgdg13+1))
Type "help" for help.
```

```sql
airflow=# CREATE DATABASE traindb;
CREATE DATABASE
airflow=# \l
                                                     List of databases
   Name    |  Owner  | Encoding | Locale Provider |  Collate   |   Ctype    | ICU Locale | ICU Rules |  Access privileges  
-----------+---------+----------+-----------------+------------+------------+------------+-----------+---------------------
 airflow   | airflow | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           | 
 postgres  | airflow | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           | 
 template0 | airflow | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           | =c/airflow         +
           |         |          |                 |            |            |            |           | airflow=CTc/airflow
 template1 | airflow | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           | =c/airflow         +
           |         |          |                 |            |            |            |           | airflow=CTc/airflow
 traindb   | airflow | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           | 
(5 rows)

airflow=# \c traindb
You are now connected to database "traindb" as user "airflow".
traindb=# \dn
      List of schemas
  Name  |       Owner       
--------+-------------------
 public | pg_database_owner
(1 row)


traindb=# CREATE TABLE public.clean_data_transactions (
    store_id          VARCHAR(20)    NOT NULL,
    store_location    VARCHAR(100),
    product_category  VARCHAR(100),
    product_id        VARCHAR(50)    NOT NULL,
    mrp               NUMERIC(12,2),
    cp                NUMERIC(12,2),
    discount          NUMERIC(12,2),
    sp                NUMERIC(12,2),
    date              DATE
);

\d public.clean_data_transactions
CREATE TABLE
                   Table "public.clean_data_transactions"
      Column      |          Type          | Collation | Nullable | Default 
------------------+------------------------+-----------+----------+---------
 store_id         | character varying(20)  |           | not null | 
 store_location   | character varying(100) |           |          | 
 product_category | character varying(100) |           |          | 
 product_id       | character varying(50)  |           | not null | 
 mrp              | numeric(12,2)          |           |          | 
 cp               | numeric(12,2)          |           |          | 
 discount         | numeric(12,2)          |           |          | 
 sp               | numeric(12,2)          |           |          | 
 date             | date                   |           |          | 

traindb=# 
```

Tablo önceden elle oluşturuldu, böylece tipler kontrolüm altında kalır. `product_id` bazı kayıtlarda harf içerdiği için `VARCHAR`, para kolonları yuvarlama hatası olmaması için `NUMERIC` seçildi.

## Adım 5: Git dal akışı

`main` dalı başlatıldı, tüm geliştirme `dev` dalında yapıldı:

```bash
git clone https://github.com/zynpbkn/dataops-store-transactions.git
cd dataops-store-transactions
git switch -c main
# .gitignore ve README.md
git add . && git commit -m "chore: initial commit"
git push -u origin main
```

![ilk-push](image-5.png)

```bash
git switch -c dev
mkdir -p dags dataops_demo
git add .
git commit -m "feat: add DAG and cleaning app"
git push -u origin dev
```

![dev-branch](image-6.png)

`dev` dalındaki DAG, `main`'e birleştirilene kadar Airflow'da **görünmedi**, çünkü Airflow yalnızca `main` dalını okur.

## Adım 6: Pull Request ve merge

`dev` → `main` Pull Request açıldı ve birleştirildi:

![pull-req](image-7.png)

![pull-req2](image-8.png)

## Adım 7: Airflow'da otomatik dağıtım

Merge sonrası Git DAG bundle yeni commit'i 30 saniye içinde aldı. Hiçbir dosya elle kopyalanmadı:

```bash
docker compose exec airflow-scheduler airflow dags list | grep store_transactions
```

Çıktıda `store_transactions_pipeline` DAG'ı ve `erkan_github_repo` bundle'ı görünür.

`SSHOperator` görevleri için Airflow'da **Admin → Connections** altında `spark_client_ssh` bağlantısı oluşturuldu (tip: SSH, host: `spark_client`, port: 22, extra: `{"no_host_key_check": true}`).

### SSH bağlantısı: `spark_client_ssh`

DAG'daki `SSHOperator` görevleri (`install_requirements`, `run_cleaning_app`) ve `copy_app_to_spark_client` görevindeki `sshpass` komutu, `spark_client` konteynerine bu bağlantıyla erişir. Bağlantı oluşturulmadığında görevler çalışmaz. Airflow'da **Admin → Connections → Add Connection** ile oluşturuldu:

| Alan | Değer |
|---|---|
| Connection ID | `spark_client_ssh` |
| Connection Type | SSH |
| Host | `spark_client` |
| Username | `ssh_train` |
| Password | `Ankara06` |
| Port | `22` (boş bırakılırsa varsayılan) |
| Extra Fields JSON | `{"no_host_key_check": true}` |

```bash
docker compose exec airflow-scheduler \
  airflow connections add spark_client_ssh \
    --conn-type ssh \
    --conn-host spark_client \
    --conn-port 22 \
    --conn-login ssh_train \
    --conn-password Ankara06 \
    --conn-extra '{"no_host_key_check": true}'
```
![spark-conn](image-11.png)
Kontrol:

```bash
docker compose exec airflow-scheduler airflow connections get spark_client_ssh
docker compose exec airflow-scheduler \
  sshpass -p Ankara06 ssh -o StrictHostKeyChecking=no ssh_train@spark_client 'echo ssh ok'
```

Parola DAG kodunda yazılı değildir. `copy_app_to_spark_client` görevi, parolayı Airflow bağlantısından `{{ conn.spark_client_ssh.password }}` şablonuyla alır.

## DAG: `store_transactions_pipeline`

Zamanlama günlük (`@daily`, `catchup=False`), `is_paused_upon_creation=False`. Görevler sırayla çalışır:

| # | Görev | Operatör | Ne yapar |
|---|---|---|---|
| 1 | `copy_app_to_spark_client` | `BashOperator` | Uygulama dosyasını `sshpass` + `scp` ile `spark_client` konteynerine kopyalar (otomatik dağıtım) |
| 2 | `install_requirements` | `SSHOperator` | `pandas`, `boto3`, `sqlalchemy`, `psycopg2-binary` paketlerini kurar |
| 3 | `run_cleaning_app` | `SSHOperator` | Temizleme uygulamasını `spark_client` içinde çalıştırır |

SSH parolası kodda yazılı değildir, Airflow bağlantısından şablonla (`{{ conn.spark_client_ssh.password }}`) alınır.

![airflow](image-9.png)

3 görev de başarılı (yeşil) tamamlandı.

## Temizleme uygulaması

`dataops_demo/clean_store_transactions.py`, `spark_client` içinde çalışır. RustFS'ten `s3://dataops-bronze/raw/dirty_store_transactions.csv` dosyasını `http://rustfs:9000` endpoint'i ile okur, temizler ve PostgreSQL'e yazar.

Uygulanan temizleme kuralları:

| # | Kural | Gerekçe |
|---|---|---|
| 1 | Kolon adları küçük harfe çevrilir, boşluklar `_` yapılır | Tutarlı kolon adları |
| 2 | Metin kolonlarında baştaki/sondaki boşluklar silinir, boş metin eksik değer sayılır | Tutarsız yazım |
| 3 | `store_location` içinde harf, rakam ve boşluk dışındaki karakterler silinir (`New York(`, `New York+`, `New York!` → `New York`) | Aynı şehir farklı yazılmış |
| 4 | `mrp`, `cp`, `discount`, `sp` kolonlarında `$` ve `,` temizlenir, sayısal tipe çevrilir | Para değerleri metin olarak geliyor |
| 5 | `date` kolonu tarih tipine çevrilir | Doğru tip |
| 6 | `store_id`, `product_id` veya tarihi eksik satırlar silinir | Anahtar bilgisi olmayan satır kullanılamaz |
| 7 | Eksik `store_location` ve `product_category` değerleri `unknown` yapılır | Satırı atmadan bilgi kaybını işaretler |
| 8 | Eksik `sp`, `mrp - discount` ile hesaplanır | `sp = mrp - discount` ilişkisi veride tutuyor |
| 9 | Hâlâ eksik sayısal değeri olan satırlar silinir | Hesaplanamayan satır |
| 10 | Negatif `mrp`, `cp`, `discount`, `sp` içeren satırlar silinir | Mantıksız değer |
| 11 | Yinelenen satırlar silinir | Tekrarlı kayıt |

**Full load:** Yazma sırasında tablo `TRUNCATE` edilir, sonra veri eklenir. Hat tekrar çalıştığında satırlar çoğalmaz.

Uygulama her çalıştığında `raw rows` ve `clean rows` değerlerini loga yazar, böylece kaç satırın silindiği görülebilir.

## Sonuç

Hat çalıştıktan sonra tablo doluydu:

```bash
docker compose exec postgres psql -U airflow -d traindb \
  -c "SELECT COUNT(*) FROM public.clean_data_transactions;"
docker compose exec postgres psql -U airflow -d traindb \
  -c "SELECT * FROM public.clean_data_transactions LIMIT 20;"
```


```bash

traindb=# SELECT * FROM public.clean_data_transactions LIMIT 20;
 store_id | store_location | product_category | product_id |  mrp  |  cp   | discount |  sp   |    date    
----------+----------------+------------------+------------+-------+-------+----------+-------+------------
 YR7220   | New York       | Electronics      | 12254943   | 31.00 | 20.77 |     1.86 | 29.14 | 2019-11-26
 YR7220   | New York       | Furniture        | 72619323C  | 15.00 |  9.75 |     1.50 | 13.50 | 2019-11-26
 YR7220   | New York       | Electronics      | 34161682B  | 88.00 | 62.48 |     4.40 | 83.60 | 2019-11-26
 YR7220   | New York       | Kitchen          | 79411621   | 91.00 | 58.24 |     3.64 | 87.36 | 2019-11-26
 YR7220   | New York       | Fashion          | 39520263T  | 85.00 | 51.00 |     2.55 | 82.45 | 2019-11-26
 YR7220   | New York       | Kitchen          | 93809204   | 37.00 | 24.05 |     0.74 | 36.26 | 2019-11-26
 YR7220   | New York       | Cosmetics        | 86610412D  | 80.00 | 48.80 |     6.40 | 73.60 | 2019-11-26
 YR7220   | New York       | Kitchen          | 52503356^  | 71.00 | 42.60 |     5.68 | 65.32 | 2019-11-26
 YR7220   | New York       | Kitchen          | 77516479   | 92.00 | 56.12 |     3.68 | 88.32 | 2019-11-26
 YR7220   | New York       | Cosmetics        | 47334289   | 16.00 | 10.72 |     0.96 | 15.04 | 2019-11-26
 YR7220   | New York       | Cosmetics        | 87566223^  | 38.00 | 23.18 |     2.66 | 35.34 | 2019-11-26
 YR7220   | New York       | Electronics      | 54074401^  | 26.00 | 17.68 |     0.52 | 25.48 | 2019-11-26
 YR7220   | New York       | Fashion          | 24246520G  | 45.00 | 30.15 |     1.35 | 43.65 | 2019-11-26
 YR7220   | New York       | Cosmetics        | 61138610   | 83.00 | 57.27 |     1.66 | 81.34 | 2019-11-26
 YR7220   | New York       | Kitchen          | 69018554   | 55.00 | 37.40 |     1.65 | 53.35 | 2019-11-26
 YR7220   | New York       | Groceries        | 11950073P  | 13.00 |  7.93 |     0.39 | 12.61 | 2019-11-26
 YR7220   | New York       | Fashion          | 86404418   | 69.00 | 48.30 |     4.83 | 64.17 | 2019-11-26
 YR7220   | New York       | Fashion          | 91763000   | 18.00 | 11.70 |     0.36 | 17.64 | 2019-11-26
 YR7220   | New York       | Groceries        | 53648681   | 52.00 | 36.92 |     1.04 | 50.96 | 2019-11-26
```

![sonuç](image-10.png)

Satır sayısı: **`<COUNT çıktısını buraya yazın>`**

DAG iki kez çalıştırıldığında satır sayısı değişmedi (full load): **`<ikinci çalıştırma sonrası COUNT>`**

## Bilinen iyileştirme

Sonuç tablosunda bazı `product_id` değerlerinin sonunda `^` karakteri kalmıştır (ör. `52503356^`). Mevcut kurallar bu kolondaki özel karakterleri temizlemiyor. Sonraki değişiklikte `product_id` için harf ve rakam dışındaki karakterlerin silinmesi planlanıyor. Bu değişiklik de aynı akışla (`dev` → PR → `main`) yayınlanacak ve Airflow'un yeni sürümü elle müdahale olmadan alması gösterilecek.

## Kontrol listesi

- [x] Veri `dataops-bronze/raw/dirty_store_transactions.csv` yolunda
- [x] Repo private, geliştirme `dev` dalında yapıldı
- [x] PR ile `main`'e birleştirildi
- [x] `dev` dalındaki DAG, merge'e kadar Airflow'da görünmedi
- [x] Uygulama `SSHOperator` ile `spark_client` içinde çalışıyor
- [x] Uygulama RustFS'ten okuyup `traindb.public.clean_data_transactions` tablosuna yazıyor
- [x] Kod ve DAG dosyaları konteynerlere elle kopyalanmadı
- [x] Parolalar ve PAT repoya commit edilmedi (`.env`, sertifikalar ve CSV `.gitignore` içinde)
# -DataOps-Assignment-Instructions
