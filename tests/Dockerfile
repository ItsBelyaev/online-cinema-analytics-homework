FROM python:3.12-alpine

WORKDIR /tests
COPY tests/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY tests/integration_test.py .

CMD ["python", "integration_test.py"]
