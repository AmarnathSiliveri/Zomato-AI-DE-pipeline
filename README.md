# Zomato AI Data Engineering Pipeline

End-to-end data engineering and AI analytics pipeline built on **AWS S3**, **Snowflake**, **dbt**, **Apache Airflow**, and **Google Gemini** (inspired by Darshil Parmar's Zomato AI Data Engineering project).

## Architecture

1. **Ingestion (`AWS S3` -> `Snowflake`)**: Raw CSV/dataset files are uploaded to an S3 bucket and loaded into `ZOMATO.RAW` tables via `COPY INTO` from `@ZOMATO.RAW.ZOMATO_RAW_STAGE`.
2. **Transformation (`dbt`)**: Core staging views (`ZOMATO.STAGING`) and dimensional/mart tables (`ZOMATO.MARTS`) are built in Snowflake.
3. **Orchestration (`Apache Airflow`)**: Daily DAG (`zomato_batch`) orchestrates raw table reloads, core dbt builds, AI review enrichment, and AI mart builds.
4. **AI & Analytics (`Streamlit` + `Gemini` + `SentenceTransformers`)**:
   - **Review Enrichment** (`ai/enrich_reviews.py`): Classifies customer reviews into sentiment, score, topic, and key issues into `ZOMATO.AI.REVIEW_ENRICHED`.
   - **RAG Chat** (`ai/rag_chat.py`): Semantic search over reviews (`all-MiniLM-L6-v2`) with Gemini-powered Q&A.
   - **Text-to-SQL** (`ai/text_to_sql.py`): Natural-language-to-Snowflake-SQL Streamlit app over the marts layer.

## Repository Structure

```text
ZOMATO-AI-DE-PIPELINE/
├── ai/
│   ├── .env.example              # Template for Snowflake & Gemini credentials
│   ├── enrich_reviews.py         # Batch review sentiment/topic enrichment
│   ├── rag_chat.py               # Streamlit RAG app for review Q&A
│   └── text_to_sql.py            # Streamlit Text-to-SQL app
├── airflow/
│   ├── .env.example              # Template for Airflow Snowflake credentials
│   ├── Dockerfile                # Custom Airflow 3.0.3 image with Snowflake & dbt
│   ├── docker-compose.yaml       # Local Airflow stack
│   └── dags/
│       └── zomato_batch.py       # Daily orchestration DAG
├── zomato/                       # dbt project
│   ├── dbt_project.yml
│   ├── profiles.yml.example      # Template for dbt Snowflake connection
│   ├── macros/
│   └── models/
│       ├── staging/              # Staging views & source definitions
│       └── marts/                # Dimensions, facts, and analytics marts
├── learning/                     # Project notes
├── requirements.txt              # Python dependencies
└── .gitignore
```

## Setup Instructions

### 1. Clone & Create Virtual Environment
```bash
git clone <your-repo-url>
cd ZOMATO-AI-DE-PIPELINE
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# macOS/Linux:
# source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure Credentials (Do Not Commit Real Secrets)
Copy the example templates and fill in your own credentials:
- `ai/.env.example` -> `ai/.env`
- `airflow/.env.example` -> `airflow/.env`
- `zomato/profiles.yml.example` -> `zomato/profiles.yml`

### 3. Data & Snowflake Setup
- Create an AWS S3 bucket and upload the Zomato dataset files (`restaurants`, `users`, `food`, `menu`, `orders`, `order_items`, `reviews`) to their respective folders.
- Configure your Snowflake warehouse (`ZOMATO_WH`), database (`ZOMATO`), `RAW` stage (`@ZOMATO.RAW.ZOMATO_RAW_STAGE`), and target schemas.

### 4. Run dbt Models
```bash
cd zomato
dbt build --profiles-dir .
```

### 5. Run Airflow (Optional)
```bash
cd airflow
docker compose up -d --build
```

### 6. Run AI Apps
```bash
cd ai
python enrich_reviews.py
streamlit run rag_chat.py
streamlit run text_to_sql.py
```
