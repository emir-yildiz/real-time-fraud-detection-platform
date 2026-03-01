"""Fraud detection logic with sliding window aggregation."""
import time
from collections import deque
from datetime import datetime
from typing import Dict, Tuple


class FraudDetector:
    """Fraud detector with sliding window aggregation."""
    
    def __init__(self, window_size_seconds: int = 60):
        self.window_size_seconds = window_size_seconds
        self.user_windows: Dict[str, deque] = {}
    
    def calculate_risk_score(self, transaction: dict) -> Tuple[float, str, dict]:
        """
        Calculate fraud risk score for a transaction.
        
        Returns:
            Tuple of (risk_score, reason, window_stats)
        """
        user_id = transaction["user_id"]
        amount = transaction["amount"]
        timestamp_ms = transaction["timestamp"]
        
        # Initialize window for new users
        if user_id not in self.user_windows:
            self.user_windows[user_id] = deque()
        
        # Get user's transaction window
        window = self.user_windows[user_id]
        
        # Remove old transactions outside the window
        cutoff_time = timestamp_ms - (self.window_size_seconds * 1000)
        while window and window[0]["timestamp"] < cutoff_time:
            window.popleft()
        
        # Add current transaction to window
        window.append({
            "timestamp": timestamp_ms,
            "amount": amount
        })
        
        # Calculate window statistics
        window_tx_count = len(window)
        window_total_amount = sum(tx["amount"] for tx in window)
        window_avg_amount = window_total_amount / window_tx_count if window_tx_count > 0 else 0
        
        # Calculate risk score based on multiple factors
        risk_score = 0.0
        reasons = []
        
        # Factor 1: High transaction amount
        if amount > 2000:
            risk_score += 30
            reasons.append("high_amount")
        elif amount > 1000:
            risk_score += 15
            reasons.append("elevated_amount")
        
        # Factor 2: Rapid transactions (velocity)
        if window_tx_count > 5:
            risk_score += 25
            reasons.append("high_velocity")
        elif window_tx_count > 3:
            risk_score += 10
            reasons.append("elevated_velocity")
        
        # Factor 3: Unusual amount compared to user's pattern
        if window_tx_count > 1 and amount > window_avg_amount * 3:
            risk_score += 20
            reasons.append("unusual_amount_pattern")
        
        # Factor 4: Total spending in window
        if window_total_amount > 5000:
            risk_score += 15
            reasons.append("high_window_total")
        
        # Factor 5: Very small amounts (potential testing)
        if amount < 1.0:
            risk_score += 10
            reasons.append("micro_transaction")
        
        # Cap risk score at 100
        risk_score = min(risk_score, 100.0)
        
        # Determine primary reason
        if not reasons:
            reason = "normal_transaction"
        else:
            reason = ", ".join(reasons)
        
        window_stats = {
            "window_tx_count": window_tx_count,
            "window_total_amount": round(window_total_amount, 2)
        }
        
        return risk_score, reason, window_stats
    
    def cleanup_old_windows(self):
        """Clean up windows for inactive users."""
        current_time = int(datetime.now().timestamp() * 1000)
        cutoff_time = current_time - (self.window_size_seconds * 1000 * 2)
        
        users_to_remove = []
        for user_id, window in self.user_windows.items():
            if not window or window[-1]["timestamp"] < cutoff_time:
                users_to_remove.append(user_id)
        
        for user_id in users_to_remove:
            del self.user_windows[user_id]
