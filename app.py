from fastapi import FastAPI
from pydantic import BaseModel
from typing import Any, Dict, List
import base64
import random
from datetime import datetime, timedelta, timezone
import concurrent.futures
import json
import hashlib
import hmac

app = FastAPI(
    title='Simple CRUD API',
    description='A simple API with one POST and one GET endpoint',
    version='1.0',
    docs_url='/swagger/'
)

# Simple data storage
data_storage: List[Dict[str, Any]] = []
data_cache: Dict[str, str] = {}

# Simple model for FastAPI
class DataModel(BaseModel):
    data: Any

class PatientBaselineModel(BaseModel):
    tenant_id: str
    patient_id: str
    metric: str
    mean: float
    stddev: float
    threshold: float
    
class BatchDataModel(BaseModel):
    tenant_id: str
    patient_id: str
    metric: str
    value: float
    timestamp: str
    
class GetPatientDataModel(BaseModel):
    tenant_id: str
    patient_id: str
    timestamp: str

class DeletePatientDataModel(BaseModel):
    tenant_id: str
    patient_id: str


class AlertModel(BaseModel):
    tenant_id: str
    patient_id: str
    metric: str
    value: float
    timestamp: str
    zscore: float
    threshold: float
    
patient_baseline_storage: List[Dict[str, Any]] = []
batch_data_storage: List[Dict[str, Any]] = []
alert_storage: Dict[str, Any] = {}

@app.post('/patient-baseline', response_model=List[PatientBaselineModel], status_code=201)
async def create_patient_baseline(patient_baselines: List[PatientBaselineModel]) -> List[PatientBaselineModel]:
    for patient_baseline in patient_baselines:
        metric = patient_baseline.metric
        mean = patient_baseline.mean
        stddev = patient_baseline.stddev
        threshold = patient_baseline.threshold
        if metric is None or metric == '':
            raise ValueError('Metric is required')
        if stddev is None or stddev == 0:
            raise ValueError('Stddev is required')
        if threshold is None or threshold == 0:
            raise ValueError('Threshold is required')
        patient_baseline_storage.append(patient_baseline.dict())
    return patient_baselines

@app.post('/batch-data', status_code=201)
async def create_batch_data(batch_data: List[BatchDataModel]):
    print(f"Processing {len(batch_data)} data points")
    
    # Calculate zscore if it's above threshold return alert
    # Default threshold is 2.5 If user doesn't have baseline
    
    # We are {tenant_id, patient_id, metric, timestamp} if these values are same we consider it as duplicate and we need to remove it
    standardized_data = []
    seen_combinations = set()
    
    for data in batch_data:
        patient_id = data.patient_id
        tenant_id = data.tenant_id
        metric = data.metric
        value = data.value
        timestamp = datetime.fromisoformat(data.timestamp).astimezone(timezone.utc)
        
        # Skip if value is None or 0 (as per original logic)
        if value is None or value == 0:
            continue
            
        # Check for duplicates based on tenant_id, patient_id, metric, timestamp
        combination_key = (tenant_id, patient_id, metric, timestamp)
        if combination_key in seen_combinations:
            continue
        seen_combinations.add(combination_key)
        
        # Find patient baseline
        patient_baseline = None
        for baseline in patient_baseline_storage:
            if (baseline.get('patient_id') == patient_id and 
                baseline.get('tenant_id') == tenant_id and 
                baseline.get('metric') == metric):
                patient_baseline = baseline
                break
        
        if patient_baseline:
            mean = patient_baseline['mean']
            stddev = patient_baseline['stddev']
            threshold = patient_baseline['threshold']
            # Calculate z-score only when we have valid baseline data
            if stddev is not None and stddev != 0:
                zscore = (value - mean) / stddev
            else:
                zscore = 0
        else:
            # No baseline data - cannot calculate meaningful z-score
            mean = 0
            stddev = 0
            threshold = 2.5
            zscore = 0  # Set to 0 when no baseline data
            
        def hmapt(*args, secret=b'super_secret_key'):
            joined = ":".join(str(a) for a in args)
            return hmac.new(secret, joined.encode('utf-8'), hashlib.sha256).hexdigest()

        unique_id = hmapt(tenant_id, patient_id, metric, timestamp.isoformat())
        
        # Store the processed data
        processed_data = {
            'unique_id': unique_id,
            'tenant_id': tenant_id,
            'patient_id': patient_id,
            'metric': metric,
            'value': value,
            'timestamp': timestamp.strftime('%Y-%m-%dT%H:%M:%S.000Z'),
            'zscore': zscore,
            'threshold': threshold,
        }
        
        standardized_data.append(processed_data)
        
        # Create alert if z-score exceeds threshold
        if zscore > threshold:
            alert_storage[unique_id] = processed_data.copy()
    
    print(f"Processed {len(standardized_data)} unique data points")
    print(f"Generated {len(alert_storage)} alerts")
    
    # Append to batch_data_storage
    batch_data_storage.extend(standardized_data)
    
    return {
        'processed_data': standardized_data,
        'alerts': list(alert_storage.values()),
        'summary': {
            'total_processed': len(standardized_data),
            'alerts_generated': len(alert_storage)
        }
    }

@app.delete('/patient-baseline', response_model=DeletePatientDataModel)
async def delete_patient_data(delete_patient_data: DeletePatientDataModel) -> DeletePatientDataModel:
    tenant_id = delete_patient_data.tenant_id
    patient_id = delete_patient_data.patient_id
    
    # Delete all data for the patient id and tenant id
    # Remove from patient_baseline_storage
    patient_baseline_storage[:] = [data for data in patient_baseline_storage 
                                  if not (data.get('tenant_id') == tenant_id and data.get('patient_id') == patient_id)]
    
    # Remove from alert_storage
    alerts_to_remove = [key for key, data in alert_storage.items() 
                       if data.get('tenant_id') == tenant_id and data.get('patient_id') == patient_id]
    for key in alerts_to_remove:
        del alert_storage[key]
    
    # Remove from batch_data_storage
    batch_data_storage[:] = [data for data in batch_data_storage 
                            if not (data.get('tenant_id') == tenant_id and data.get('patient_id') == patient_id)]
    
    return delete_patient_data


# Single POST endpoint - accepts any data
@app.post('/data', response_model=DataModel, status_code=201)
async def create_data(data: DataModel) -> DataModel:
    sample_data = {
        "Name": "John Q. Public",
        "Email": "alice.smith@hospital.org",
        "Phone": "(415) 555-1209",
        "MRN": "MRN: 1234567",
        "DATE": "12 Mar 2024",
        "Address": {
            "Address Line 1": "123 Main St",
            "Address Line 2": "Boston, MA 02115"
        }
    }
    

    return DataModel(data={'dummy': 'dummy'})

@app.get('/data', response_model=DataModel)
async def get_all_data() -> DataModel:
    """Get all data"""
    return DataModel(data=data_storage)

if __name__ == '__main__':
    import uvicorn
    print("🚀 Starting Simple CRUD API Server...")
    print("📝 Available endpoints:")
    print("  POST   /data - Create data (accepts any JSON)")
    print("  GET    /data - Get all data")
    print("\n🌐 Server will be available at: http://localhost:5001")
    print("📚 Swagger UI will be available at: http://localhost:5001/swagger/")
    uvicorn.run(app, host='0.0.0.0', port=5001)