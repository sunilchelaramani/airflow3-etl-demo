"""
Notifications module for ETL pipeline
"""

from .discord_notifications import send_discord_notification

__all__ = ['send_discord_notification']

