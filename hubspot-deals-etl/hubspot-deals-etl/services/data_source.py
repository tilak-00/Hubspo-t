import dlt
import logging
from typing import Dict, List, Any, Iterator, Optional, Callable
from datetime import datetime, timezone
from .api_service import APIService
from loki_logger import get_logger


def create_data_source(
    job_config: Dict[str, Any],
    auth_config: Dict[str, Any],
    filters: Dict[str, Any],
    checkpoint_callback: Optional[Callable] = None,
    check_cancel_callback: Optional[Callable] = None,
    check_pause_callback: Optional[Callable] = None,
    resume_from: Optional[Dict[str, Any]] = None,
):
    """
    Create DLT source function for HubSpot deals extraction with checkpoint support
    """
    logger = get_logger(__name__)
    api_service = APIService(base_url="https://api.hubapi.com")

    access_token = auth_config.get("accessToken")
    if not access_token:
        raise ValueError("No access token found in auth configuration")

    organization_id = job_config.get("organizationId")
    if not organization_id:
        raise ValueError("No organization ID found in job configuration")

    @dlt.resource(name="deal_properties", write_disposition="replace", primary_key="name")
    def get_deal_properties() -> Iterator[Dict[str, Any]]:
        """Extract deal properties schema"""
        try:
            logger.info("Starting deal properties extraction")
            data = api_service.get_deal_properties(access_token)
            for property_def in data.get('results', []):
                property_def.update({
                    '_extracted_at': datetime.now(timezone.utc).isoformat(),
                    '_scan_id': filters.get('scan_id'),
                    '_organization_id': organization_id
                })
                yield property_def
        except Exception as e:
            logger.error(f"Error extracting deal properties: {e}")
            raise

    @dlt.resource(name="deals", write_disposition="replace", primary_key="id")
    def get_deals() -> Iterator[Dict[str, Any]]:
        """Extract deals with checkpoint support"""
        job_id = filters.get("scan_id", "unknown")
        
        # Initialize state from resume_from if available
        if resume_from:
            after = resume_from.get("cursor")
            page_count = resume_from.get("page_number", 0)
            total_records = resume_from.get("records_processed", 0)
            logger.info(f"Resuming deals extraction from page {page_count + 1}, cursor: {after}")
        else:
            after = None
            page_count = 0
            total_records = 0
            logger.info("Starting fresh deals extraction")

        checkpoint_interval = 10
        
        # Get all properties for extraction
        try:
            prop_data = api_service.get_deal_properties(access_token)
            all_properties = [p['name'] for p in prop_data.get('results', [])]
        except:
            all_properties = ['dealname', 'amount', 'closedate', 'dealstage', 'pipeline']

        while page_count < 5000:  # Safety limit
            try:
                # Check for cancellation or pause
                if check_cancel_callback and check_cancel_callback(job_id):
                    logger.info("Extraction cancelled by user")
                    break
                if check_pause_callback and check_pause_callback(job_id):
                    logger.info("Extraction paused by user")
                    if checkpoint_callback:
                        checkpoint_callback(job_id, {
                            "phase": "deals_paused",
                            "records_processed": total_records,
                            "cursor": after,
                            "page_number": page_count
                        })
                    break

                # Fetch page
                data = api_service.get_data(
                    access_token=access_token,
                    limit=100,
                    after=after,
                    properties=all_properties,
                    associations=['contacts', 'companies']
                )

                deals = data.get("results", [])
                if not deals:
                    logger.info("No more deals to process")
                    break

                for deal in deals:
                    # Flatten deal properties
                    record = {
                        'id': deal.get('id'),
                        'created_at': deal.get('createdAt'),
                        'updated_at': deal.get('updatedAt'),
                        'archived': deal.get('archived'),
                        **deal.get('properties', {})
                    }
                    
                    # Handle associations (simplified)
                    if 'associations' in deal:
                        for assoc_type, assoc_data in deal['associations'].items():
                            record[f'associated_{assoc_type}'] = [
                                a['id'] for a in assoc_data.get('results', [])
                            ]

                    record.update({
                        '_extracted_at': datetime.now(timezone.utc).isoformat(),
                        '_scan_id': job_id,
                        '_organization_id': organization_id,
                        '_page_number': page_count + 1
                    })
                    yield record
                    total_records += 1

                page_count += 1
                
                # Update 'after' cursor for next page
                if data.get("paging") and data["paging"].get("next"):
                    after = data["paging"]["next"].get("after")
                else:
                    after = None

                # Checkpointing
                if checkpoint_callback and page_count % checkpoint_interval == 0:
                    checkpoint_callback(job_id, {
                        "phase": "deals_in_progress",
                        "records_processed": total_records,
                        "cursor": after,
                        "page_number": page_count
                    })

                if not after:
                    if checkpoint_callback:
                        checkpoint_callback(job_id, {
                            "phase": "deals_completed",
                            "records_processed": total_records,
                            "cursor": None,
                            "page_number": page_count
                        })
                    break

            except Exception as e:
                logger.error(f"Error on page {page_count + 1}: {e}")
                if checkpoint_callback:
                    checkpoint_callback(job_id, {
                        "phase": "deals_error",
                        "records_processed": total_records,
                        "cursor": after,
                        "page_number": page_count,
                        "error": str(e)
                    })
                raise e

    return [get_deal_properties, get_deals]