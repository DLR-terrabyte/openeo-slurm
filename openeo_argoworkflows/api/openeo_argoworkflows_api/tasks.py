import os
import jwt
import json
import requests
from datetime import timedelta
from fastapi import HTTPException
from openeo_fastapi.api.types import Status
from typing import Any

from openeo_fastapi.client.psql.engine import modify
from openeo_argoworkflows_api.psql.models import ArgoJob
from openeo_argoworkflows_api.settings import ExtendedAppSettings

settings = ExtendedAppSettings()

def get_service_token(client_id, client_secret):
    # Fall back to the main client if no separate client (e.g. CLIENT_ID_STATUS) is configured.
    if not client_id:
        client_id = os.getenv('CLIENT_ID')
        client_secret = os.getenv('CLIENT_SECRET')
    token_response2 = requests.post(
      os.getenv('OIDC_URL') + "protocol/openid-connect/token",
      headers={"Content-Type": "application/x-www-form-urlencoded"},
      data={
        "client_id": client_id,
        "client_secret": client_secret,
        "grant_type": "client_credentials",
        "scope": "slurmrest",
     },
    )
    token_response2.raise_for_status()
    token_data2 = token_response2.json()
    token = token_data2["access_token"]
    return token


def get_slurm_payload(process_graph, username, openeo_job_id, processing_parameters=None):
    if not os.path.exists('/config/sbatch_template.sh'):
        raise HTTPException(
            status_code=500, detail=f"Could not find sbatch template file."
        )
    slurm_content = open('/config/sbatch_template.sh').read()
    slurm_content = slurm_content.replace('$PROCESS_GRAPH', process_graph)
    slurm_content = slurm_content.replace('$USER', username)
    slurm_content = slurm_content.replace('$OPENEO_JOB_ID', openeo_job_id)
    processing_parameters = processing_parameters or {}

    partition = (
        processing_parameters.get("partition")
        or os.getenv("SLURM_PARTITION_DEFAULT")
    )
    cpus_per_task = processing_parameters.get("cpus_per_task")
    if cpus_per_task is None and os.getenv("SLURM_CPUS_PER_TASK_DEFAULT"):
        cpus_per_task = int(os.getenv("SLURM_CPUS_PER_TASK_DEFAULT"))

    # openEO exposes memory in GiB, while the SLURM REST job description
    # expects memory_per_node in MiB.
    memory_gib = processing_parameters.get("memory")
    if memory_gib is None and os.getenv("SLURM_MEMORY_DEFAULT"):
        memory_gib = int(os.getenv("SLURM_MEMORY_DEFAULT"))

    # openEO exposes the time limit in minutes, matching the SLURM REST API.
    time_limit = processing_parameters.get("time_limit")
    if time_limit is None and os.getenv("SLURM_TIME_LIMIT_DEFAULT"):
        time_limit = int(os.getenv("SLURM_TIME_LIMIT_DEFAULT"))

    job = {
        "name": "openeo",
        "standard_output": os.getenv('SLURM_JOB_STDOUT'),
        "standard_error": os.getenv('SLURM_JOB_STDERR'),
        "current_working_directory": "/dss/dsstbyfs02/pn49cu/pn49cu-dss-0010/openeo_tb_test/tmp",
        "environment": [
            "SLURM_GET_USER_ENV=1"
        ],
    }

    if partition:
        job["partition"] = partition
    if cpus_per_task is not None:
        job["cpus_per_task"] = cpus_per_task
    if memory_gib is not None:
        job["memory_per_node"] = memory_gib * 1024
    if time_limit is not None:
        job["time_limit"] = {"set": True, "number": time_limit}

    payload = {
        "job": job,
        "script": slurm_content,
    }
    return payload


def submit_job(access_token, process_graph, openeo_job_id, processing_parameters=None):
    client_id = os.getenv('CLIENT_ID')
    client_secret = os.getenv('CLIENT_SECRET')
    username = jwt.decode(access_token, options={"verify_signature": False})['preferred_username']
    payload = get_slurm_payload(
        json.dumps(process_graph), username, openeo_job_id, processing_parameters=processing_parameters
    )
    headers = {"Authorization": f"Bearer {access_token},{get_service_token(client_id, client_secret)}"}
    response = requests.post(os.getenv('SLURM_REST_API') + "/job/submit", json=payload, headers=headers)
    slurm_job = response.json()
    return slurm_job


def get_job_status(job_id, access_token=None):
    if not access_token:
      client_id = os.getenv('CLIENT_ID_STATUS')
      client_secret = os.getenv('CLIENT_SECRET_STATUS')
      access_token = get_service_token(client_id, client_secret)
    
    headers = {"Authorization": f"Bearer {access_token}"}
    response = requests.get(os.getenv('SLURM_REST_API') + "/job/%s" % job_id, headers=headers)
    info = response.json()
    job_status = info['jobs'][0]['job_state'][0]
    
    if job_status in ["COMPLETED"]: 
       return Status.finished
    elif job_status in ["FAILED", "SUSPENDED", "PREEMPTED"]: 
       return Status.error
    elif job_status == "RUNNING":
       return Status.running
    else:
       return Status.queued

def cancel_job(job_id, access_token): 
    client_id = os.getenv('CLIENT_ID')
    client_secret = os.getenv('CLIENT_SECRET')
    headers = {"Authorization": f"Bearer {access_token},{get_service_token(client_id, client_secret)}"}
    response = requests.delete(os.getenv('SLURM_REST_API') + f"/job/{job_id}", headers=headers)
    slurm_job = response.json()
    return True

