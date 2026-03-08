from fastapi import FastAPI
from routes import router

app = FastAPI()

app.include_router(router)

# uvicorn main:app --host 127.0.0.1 --port 9082 --reload