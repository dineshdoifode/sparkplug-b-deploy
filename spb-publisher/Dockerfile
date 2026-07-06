FROM python:3.12-slim

WORKDIR /app

# Install protoc for compiling .proto
RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY sparkplug_b.proto .
COPY publisher.py .

# Compile Sparkplug B protobuf schema
RUN python -m grpc_tools.protoc \
    -I. \
    --python_out=. \
    sparkplug_b.proto

CMD ["python", "publisher.py"]
