# Google's pull-through mirror of Docker Hub: same image (same digest), but CI runners are not
# subject to Docker Hub's anonymous pull limit there (429 Too Many Requests).
FROM mirror.gcr.io/prefecthq/prefect:3.7.1-python3.11

# The base image lags behind Debian's security updates (Kerberos libraries)
RUN apt-get update \
 && apt-get install -y --only-upgrade libgssapi-krb5-2 libkrb5-3 libk5crypto3 libkrb5support0 \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
