"""
Date and time utilities for RCT forecast project
"""

import pandas as pd
from datetime import datetime, timedelta
from typing import Union, List, Optional
import calendar


def convert_year_period_to_date(year_period: Union[str, int]) -> pd.Timestamp:
    """
    Convert Year Period format to date.
    Handles formats like "202101", "2021/01", or "2021-01" (YYYYPPP or YYYY/PPP or YYYY-PPP).
    Returns first day of the month.
    
    Args:
        year_period: Year period in various formats
        
    Returns:
        Timestamp representing the first day of that month
    """
    year_period = str(year_period).strip()
    
    # If already in YYYYMMDD format, parse directly
    if len(year_period) == 8 and year_period.isdigit():
        try:
            return pd.to_datetime(year_period, format='%Y%m%d')
        except:
            pass
    
    # Handle YYYY/PP or YYYY-PP or YYYY/PPP or YYYY-PPP formats
    if '/' in year_period or '-' in year_period:
        delimiter = '/' if '/' in year_period else '-'
        parts = year_period.split(delimiter)
        if len(parts) == 2:
            try:
                year = int(parts[0])
                period = int(parts[1])  # 1-12 for months
                
                if 1 <= period <= 12:
                    return pd.Timestamp(year=year, month=period, day=1)
            except (ValueError, IndexError):
                pass
    
    # Parse YYYYPPP format (7 digits: YYYY + PPP, where PPP is 001-012)
    if len(year_period) == 7 and year_period.isdigit():
        try:
            year = int(year_period[:4])
            period = int(year_period[4:7])  # 001-012 for months
            
            if 1 <= period <= 12:
                return pd.Timestamp(year=year, month=period, day=1)
        except (ValueError, IndexError):
            pass
    
    # Fallback: try to parse as string
    return pd.to_datetime(year_period)


def format_date_as_yyyymmdd(date: Union[str, datetime, pd.Timestamp]) -> str:
    """
    Format date as YYYYMMDD string.
    
    Args:
        date: Input date
        
    Returns:
        Date string in format YYYYMMDD
    """
    if isinstance(date, str):
        date = pd.to_datetime(date)
    
    return date.strftime('%Y%m%d')


def generate_date_range(start_date: Union[str, datetime], 
                       end_date: Union[str, datetime], 
                       freq: str = 'MS') -> pd.DatetimeIndex:
    """
    Generate a date range with specified frequency
    
    Args:
        start_date: Start date
        end_date: End date  
        freq: Frequency string ('MS' for month start, 'D' for daily, etc.)
        
    Returns:
        DatetimeIndex with generated dates
    """
    return pd.date_range(start=start_date, end=end_date, freq=freq)


def get_fiscal_month(date: Union[str, datetime, pd.Timestamp]) -> str:
    """
    Convert date to fiscal month format (YYYY-MM)
    
    Args:
        date: Input date
        
    Returns:
        Fiscal month string in format YYYY-MM
    """
    if isinstance(date, str):
        date = pd.to_datetime(date)
    
    return date.strftime('%Y-%m')


def get_next_n_months(start_date: Union[str, datetime], n: int) -> List[str]:
    """
    Get the next n months from start_date
    
    Args:
        start_date: Starting date
        n: Number of months to generate
        
    Returns:
        List of month strings in YYYY-MM format
    """
    if isinstance(start_date, str):
        start_date = pd.to_datetime(start_date)
    
    months = []
    current_date = start_date
    
    for _ in range(n):
        months.append(get_fiscal_month(current_date))
        # Move to next month
        if current_date.month == 12:
            current_date = current_date.replace(year=current_date.year + 1, month=1)
        else:
            current_date = current_date.replace(month=current_date.month + 1)
    
    return months


def get_month_boundaries(date: Union[str, datetime]) -> tuple:
    """
    Get the first and last day of the month for a given date
    
    Args:
        date: Input date
        
    Returns:
        Tuple of (month_start, month_end)
    """
    if isinstance(date, str):
        date = pd.to_datetime(date)
    
    month_start = date.replace(day=1)
    last_day = calendar.monthrange(date.year, date.month)[1]
    month_end = date.replace(day=last_day)
    
    return month_start, month_end


def validate_date_format(date_str: str) -> bool:
    """
    Validate if a string is in YYYY-MM-DD format
    
    Args:
        date_str: Date string to validate
        
    Returns:
        True if valid, False otherwise
    """
    try:
        datetime.strptime(date_str, '%Y-%m-%d')
        return True
    except ValueError:
        return False


def get_business_days_in_month(year: int, month: int) -> int:
    """
    Get number of business days in a given month
    
    Args:
        year: Year
        month: Month
        
    Returns:
        Number of business days
    """
    start_date = datetime(year, month, 1)
    if month == 12:
        end_date = datetime(year + 1, 1, 1) - timedelta(days=1)
    else:
        end_date = datetime(year, month + 1, 1) - timedelta(days=1)
    
    business_days = pd.bdate_range(start=start_date, end=end_date)
    return len(business_days)