"""
RCT Revenue Forecasting Package — Data Loading subset
"""
from pkgutil import extend_path
__path__ = extend_path(__path__, __name__)

__version__ = "0.1.0"

from .config.config_manager import ConfigManager

try:
    from .data_loading.snowflake_loader import SnowflakeLoader
    SNOWFLAKE_AVAILABLE = True
except ImportError:
    SnowflakeLoader = None
    SNOWFLAKE_AVAILABLE = False

__all__ = ["ConfigManager"]
if SNOWFLAKE_AVAILABLE:
    __all__ += ["SnowflakeLoader"]
