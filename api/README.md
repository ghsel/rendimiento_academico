# API

Instalar dependencias:

```bash
pip install -r api/requirements.txt
```

Desde la raíz del proyecto:

```bash
uvicorn api.main:app --host 0.0.0.0 --port 8000
```

Endpoints:

- GET /
- GET /students
- GET /metrics
- GET /alerts
