"""Sender.py

Base interface for messaging services, such as Slack, SMS, Email, etc. 

"""
class SendResult(enum):
    SENT = auto()
    RETRY = auto()
    FAILURE_PERMANENT = auto()



