# The emitters, qedro, and the scripts that drive them.
FROM python:3.12-slim-trixie

# ssh-keygen, from OpenSSH, which `qedro sign --key` signs with and qedro checks
# signatures with (cordata-tech/qedro#72).
RUN apt-get update \
    && apt-get install -y --no-install-recommends openssh-client \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /lab
ENTRYPOINT ["python", "/lab/lab.py"]
