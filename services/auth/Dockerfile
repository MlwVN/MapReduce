# Auth Service image.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

RUN groupadd -g 1000 mr && useradd -u 1000 -g 1000 -m -s /bin/bash mr

WORKDIR /app

RUN pip install \
    "fastapi>=0.110.0" \
    "uvicorn[standard]>=0.27.0" \
    "pydantic>=2.5.0" \
    "sqlalchemy>=2.0.0" \
    "psycopg2-binary>=2.9.0" \
    "python-jose[cryptography]>=3.3.0" \
    "passlib[bcrypt]>=1.7.4"\
    "bcrypt==3.2.2"

COPY services/__init__.py      ./services/
COPY services/auth/            ./services/auth/

RUN chown -R mr:mr /app
USER 1000

EXPOSE 8000

CMD ["uvicorn", "services.auth.main:app", "--host", "0.0.0.0", "--port", "8000"]
