# HubSpot Deals DLT Extraction Service

This service provides a robust ETL (Extract, Transform, Load) pipeline for pulling Deal data from HubSpot CRM (v3) into a PostgreSQL database using the DLT (Data Load Tool) framework.

## Features

- **Automated Extraction**: Pulls all deal properties and associations (contacts, companies).
- **Incremental Loading**: Uses DLT checkpoints to resume from failures or pauses.
- **Tenant Isolation**: Supports multiple organizations with isolated database schemas.
- **Rate Limit Handling**: Automated retries and backoff for HubSpot API limits.
- **API Documentation**: Interactive Swagger UI at `/docs`.
- **Loki Integration**: Structured JSON logging for monitoring and business events.

## Tech Stack

- **Python 3.8+**
- **Flask**: Web framework for the API layer.
- **DLT (Data Load Tool)**: Core pipeline engine.
- **PostgreSQL**: Target destination for extracted data.
- **Redis**: Job state management and rate limiting.

## Setup Instructions

### Prerequisites

- Docker and Docker Compose
- HubSpot Private App Access Token

### Running with Docker (Recommended)

1. **Configure Environment**:
   Copy `.env.example` to `.env` and fill in your HubSpot Access Token.
   ```bash
   cp .env.example .env
   ```

2. **Start the Services**:
   ```bash
   docker-compose up -d
   ```
   This will start PostgreSQL, Redis, and the Extraction Service.

3. **Access the API**:
   - API: `http://localhost:4117/`
   - Documentation: `http://localhost:4117/docs`

### Running Locally (Manual)

1. **Install Dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

2. **Configure Database**:
   Ensure you have a PostgreSQL instance running and update the `.env` file accordingly.

3. **Start the App**:
   ```bash
   python app.py
   ```

## API Usage

### 1. Start a Scan
Initiate a new extraction job for a specific organization.

**POST** `/api/v1/scan/start`
```json
{
  "config": {
    "scanId": "unique-scan-id-001",
    "organizationId": "org-123",
    "type": ["deal"],
    "auth": {
      "accessToken": "pat-na1-your-token-here"
    },
    "filters": {
      "properties": ["dealname", "amount", "dealstage"]
    }
  }
}
```

### 2. Check Status
Monitor the progress of an active job.

**GET** `/api/v1/scan/{scan_id}/status`

### 3. Retrieve Results
Fetch extracted data once the scan is completed.

**GET** `/api/v1/results/{scan_id}/result?tableName=deals`

## Architecture Highlights

- **`APIService`**: Encapsulates HubSpot API v3 logic, including property discovery and pagination.
- **`DataSource`**: Implements DLT resources for `deal_properties` and `deals`.
- **`ExtractionService`**: Orchestrates the DLT pipeline execution and job lifecycle management.
- **Checkpointing**: Saves state every 10 pages, allowing the service to resume exactly where it left off.
- **Error Handling**: Graceful failure management with detailed logging and error checkpoints.