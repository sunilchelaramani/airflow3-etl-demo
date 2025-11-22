"""
Discord notification utilities for Airflow DAGs
"""
import json
import logging
import requests

# Discord webhook URL - Replace with your actual Discord webhook URL
DISCORD_WEBHOOK_URL = "https://discord.com/api/webhooks/YOUR_WEBHOOK_ID/YOUR_WEBHOOK_TOKEN"


def send_discord_notification(
    webhook_url: str,
    message: str,
    title: str = "Airflow Notification",
    color: int = 0x3498db,  # Default blue color
    success: bool = True
):
    """
    Send a notification to Discord via webhook
    
    Args:
        webhook_url: Discord webhook URL
        message: Message content to send
        title: Title of the embed
        color: Color code for the embed (hex as integer)
        success: Whether this is a success notification (affects color)
    """
    try:
        # Set color based on success/failure
        if success:
            color = 0x00ff00  # Green for success
        else:
            color = 0xff0000  # Red for failure
        
        # Create Discord embed payload
        embed = {
            "title": title,
            "description": message,
            "color": color,
            "timestamp": None  # Will be set by Discord
        }
        
        payload = {
            "embeds": [embed]
        }
        
        logging.info(f"Attempting to send Discord notification to webhook URL: {webhook_url[:50]}...")
        
        response = requests.post(
            webhook_url,
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=10
        )
        
        # Log response details for debugging
        logging.info(f"Discord webhook response status: {response.status_code}")
        
        if not response.ok:
            error_msg = (
                f"Discord webhook request failed with status {response.status_code}. "
                f"Response: {response.text[:500]}"
            )
            logging.error(error_msg)
            response.raise_for_status()
        
        logging.info(f"Discord notification sent successfully: {title}")
        
    except requests.exceptions.Timeout as e:
        error_msg = f"Discord webhook request timed out after 10 seconds. URL: {webhook_url[:50]}..."
        logging.error(error_msg)
        logging.error(f"Timeout error details: {str(e)}")
        raise
    except requests.exceptions.ConnectionError as e:
        error_msg = f"Discord webhook connection error. Unable to connect to webhook URL: {webhook_url[:50]}..."
        logging.error(error_msg)
        logging.error(f"Connection error details: {str(e)}")
        raise
    except requests.exceptions.HTTPError as e:
        error_msg = (
            f"Discord webhook HTTP error. Status: {e.response.status_code if hasattr(e, 'response') else 'Unknown'}. "
            f"Response: {e.response.text[:500] if hasattr(e, 'response') and e.response else 'No response'}"
        )
        logging.error(error_msg)
        logging.error(f"HTTP error details: {str(e)}")
        raise
    except requests.exceptions.RequestException as e:
        error_msg = f"Discord webhook request failed: {str(e)}"
        logging.error(error_msg)
        logging.error(f"Request error type: {type(e).__name__}")
        raise
    except Exception as e:
        error_msg = f"Unexpected error sending Discord notification: {str(e)}"
        logging.error(error_msg)
        logging.error(f"Error type: {type(e).__name__}")
        logging.exception("Full traceback:")
        raise


def send_dag_success_notification(context):
    """
    Callback function for DAG success notification
    
    Args:
        context: Airflow context dictionary
    """
    try:
        dag_id = context.get('dag').dag_id
        execution_date = context.get('data_interval_start') or context.get('logical_date')
        run_id = context.get('run_id', 'N/A')
        
        message = (
            f"**DAG Run Completed Successfully**\n\n"
            f"**DAG:** {dag_id}\n"
            f"**Run ID:** {run_id}\n"
            f"**Execution Date:** {execution_date}\n"
            f"**Status:** ✅ Success"
        )
        
        # Use hardcoded webhook URL
        if not DISCORD_WEBHOOK_URL or DISCORD_WEBHOOK_URL == "https://discord.com/api/webhooks/YOUR_WEBHOOK_ID/YOUR_WEBHOOK_TOKEN":
            logging.warning("Discord webhook URL not configured. Please update DISCORD_WEBHOOK_URL in discord_notifications.py")
            return
        
        send_discord_notification(
            webhook_url=DISCORD_WEBHOOK_URL,
            message=message,
            title=f"✅ {dag_id} - Success",
            success=True
        )
        
    except Exception as e:
        error_msg = f"CRITICAL: Failed to send Discord success notification for DAG '{dag_id}': {str(e)}"
        logging.error(error_msg)
        logging.error(f"Error type: {type(e).__name__}")
        logging.exception("Full traceback for Discord notification failure:")
        # Don't raise - we don't want notification failures to fail the DAG


def send_dag_failure_notification(context):
    """
    Callback function for DAG failure notification
    
    Args:
        context: Airflow context dictionary
    """
    try:
        dag_id = context.get('dag').dag_id
        execution_date = context.get('data_interval_start') or context.get('logical_date')
        run_id = context.get('run_id', 'N/A')
        task_instance = context.get('task_instance')
        exception = context.get('exception')
        
        # Get task information if available
        task_info = ""
        if task_instance:
            task_id = task_instance.task_id
            task_info = f"**Failed Task:** {task_id}\n"
        
        exception_info = ""
        if exception:
            exception_info = f"**Error:** {str(exception)[:500]}\n"  # Limit error message length
        
        message = (
            f"**DAG Run Failed**\n\n"
            f"**DAG:** {dag_id}\n"
            f"**Run ID:** {run_id}\n"
            f"**Execution Date:** {execution_date}\n"
            f"{task_info}"
            f"{exception_info}"
            f"**Status:** ❌ Failure"
        )
        
        # Use hardcoded webhook URL
        if not DISCORD_WEBHOOK_URL or DISCORD_WEBHOOK_URL == "https://discord.com/api/webhooks/YOUR_WEBHOOK_ID/YOUR_WEBHOOK_TOKEN":
            logging.warning("Discord webhook URL not configured. Please update DISCORD_WEBHOOK_URL in discord_notifications.py")
            return
        
        send_discord_notification(
            webhook_url=DISCORD_WEBHOOK_URL,
            message=message,
            title=f"❌ {dag_id} - Failure",
            success=False
        )
        
    except Exception as e:
        error_msg = f"CRITICAL: Failed to send Discord failure notification for DAG '{dag_id}': {str(e)}"
        logging.error(error_msg)
        logging.error(f"Error type: {type(e).__name__}")
        logging.exception("Full traceback for Discord notification failure:")
        # Don't raise - we don't want notification failures to fail the DAG

