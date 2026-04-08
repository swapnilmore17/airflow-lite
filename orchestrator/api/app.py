from fastapi import FastAPI

from orchestrator.api.routes import router

app = FastAPI(title="airflow-lite-api")
app.include_router(router)
