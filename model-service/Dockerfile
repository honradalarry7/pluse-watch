FROM python:3.9-slim-bullseye
WORKDIR /app
COPY model-service/requirements.txt .
RUN pip install --no-cache-dir torch==1.10.2+cpu -f https://download.pytorch.org/whl/torch_stable.html \
 && pip install --no-cache-dir -r requirements.txt
COPY model-service/ .
COPY data/train.csv /data/train.csv
RUN python train.py /data/train.csv
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]
