"""
Snowflake Data Loader with Delta Loading Capability

Handles data extraction from Snowflake with incremental loading to prevent duplicates.
"""

import pandas as pd
import snowflake.connector
try:
    from sqlalchemy import create_engine  # type: ignore
except Exception:  # ImportError or missing deps
    create_engine = None  # type: ignore[assignment,misc]
from typing import Optional, Dict, Any, List
import logging
from datetime import datetime, timedelta
from ..config.config_manager import ConfigManager
from ..utils.date_utils import convert_year_period_to_date

logger = logging.getLogger(__name__)


class SnowflakeLoader:
    """Handles Snowflake data loading with delta capabilities"""
    
    def __init__(self, config_manager: ConfigManager):
        """
        Initialize Snowflake loader
        
        Args:
            config_manager: Configuration manager instance
        """
        self.config = config_manager
        self.connection = None
        self.engine = None
        
    def connect(self):
        """Establish connection to Snowflake"""
        try:
            connection_params = {
                'account': self.config.get('snowflake.account'),
                'user': self.config.get('snowflake.user'),
                'warehouse': self.config.get('snowflake.warehouse'),
                'database': self.config.get('snowflake.database'),
                'schema': self.config.get('snowflake.schema'),
                'role': self.config.get('snowflake.role')
            }
            
            # Handle authentication - either password or external browser
            authenticator = self.config.get('snowflake.authenticator')
            if authenticator and authenticator.lower() == 'externalbrowser':
                connection_params['authenticator'] = 'externalbrowser'
            else:
                password = self.config.get('snowflake.password')
                if password:
                    connection_params['password'] = password
            
            # Validate required parameters
            required_params = ['account', 'user']
            missing_params = [p for p in required_params if not connection_params[p]]
            if missing_params:
                raise ValueError(f"Missing required Snowflake parameters: {missing_params}")
            
            self.connection = snowflake.connector.connect(**connection_params)
            
            # Create SQLAlchemy engine for pandas integration
            # Note: SQLAlchemy engine not needed for externalbrowser auth in this implementation
            # We'll use the cursor-based approach instead
            if 'password' in connection_params:
                engine_url = (
                    f"snowflake://{connection_params['user']}:{connection_params['password']}"
                    f"@{connection_params['account']}/{connection_params['database']}"
                    f"/{connection_params['schema']}?warehouse={connection_params['warehouse']}"
                    f"&role={connection_params['role']}"
                )
                if create_engine is None:
                    raise ImportError(
                        "SQLAlchemy not installed. Install snowflake-sqlalchemy only if you need Engine-based loading."
                    )
                self.engine = create_engine(engine_url)
            else:
                # For externalbrowser auth, engine creation is skipped
                self.engine = None
                logger.info("Using externalbrowser authentication - SQLAlchemy engine not created")
            
            logger.info("Successfully connected to Snowflake")
            
        except Exception as e:
            logger.error(f"Failed to connect to Snowflake: {e}")
            raise
    
    def disconnect(self):
        """Close Snowflake connection"""
        if self.connection:
            self.connection.close()
            logger.info("Disconnected from Snowflake")
    
    def get_last_checkpoint(self) -> Optional[datetime]:
        """
        Get the last checkpoint timestamp for delta loading
        
        Returns:
            Last checkpoint timestamp or None if no checkpoint exists
        """
        if not self.config.get('delta_loading.enabled'):
            return None
            
        state_table = self.config.get('delta_loading.state_table')
        checkpoint_column = self.config.get('delta_loading.checkpoint_column')
        
        try:
            query = f"""
            SELECT MAX({checkpoint_column}) as last_checkpoint
            FROM {state_table}
            WHERE process_name = 'revenue_forecast_data_load'
            """

            if self.engine is not None:
                result = pd.read_sql(query, self.engine)
                checkpoint = result.iloc[0].get('last_checkpoint', None)
            else:
                with self.connection.cursor() as cursor:
                    cursor.execute(query)
                    row = cursor.fetchone()
                    checkpoint = row[0] if row else None
            
            if pd.isna(checkpoint):
                logger.info("No previous checkpoint found, will perform full load")
                return None
            
            logger.info(f"Last checkpoint found: {checkpoint}")
            return checkpoint
            
        except Exception as e:
            logger.warning(f"Could not retrieve checkpoint: {e}. Performing full load.")
            return None
    
    def update_checkpoint(self, checkpoint_time: datetime):
        """
        Update the checkpoint timestamp
        
        Args:
            checkpoint_time: New checkpoint timestamp
        """
        if not self.config.get('delta_loading.enabled'):
            return
            
        state_table = self.config.get('delta_loading.state_table')
        checkpoint_column = self.config.get('delta_loading.checkpoint_column')
        date_format = self.config.get('data_source.date_format', 'default')

        if date_format == 'year_period':
            checkpoint_value = convert_year_period_to_date(checkpoint_time)
        else:
            checkpoint_value = pd.to_datetime(checkpoint_time)

        checkpoint_value = checkpoint_value.strftime('%Y-%m-%d %H:%M:%S')
        
        try:
            # Create state table if it doesn't exist
            create_table_query = f"""
            CREATE TABLE IF NOT EXISTS {state_table} (
                process_name STRING,
                {checkpoint_column} TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
            )
            """
            
            with self.connection.cursor() as cursor:
                cursor.execute(create_table_query)
                
                # Insert or update checkpoint
                upsert_query = f"""
                MERGE INTO {state_table} AS target
                USING (SELECT 'revenue_forecast_data_load' as process_name, 
                              '{checkpoint_value}' as {checkpoint_column}) AS source
                ON target.process_name = source.process_name
                WHEN MATCHED THEN 
                    UPDATE SET {checkpoint_column} = source.{checkpoint_column},
                               updated_at = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN 
                    INSERT (process_name, {checkpoint_column})
                    VALUES (source.process_name, source.{checkpoint_column})
                """
                
                cursor.execute(upsert_query)
                
            logger.info(f"Checkpoint updated to: {checkpoint_value}")
            
        except Exception as e:
            logger.error(f"Failed to update checkpoint: {e}")
            raise
    
    def load_daily_history(self) -> pd.DataFrame:
        """
        Load daily-grain revenue history from the Invoice Data Mart.

        Uses the ``daily_history_source`` config block to query
        ``RNA_RCT_TMT_INVOICE_DATA_MART_5YEARS`` (or similar), aggregate
        ``LINE_TOTAL`` by date and ``ROLL_UP_SHOP``, and return a tidy
        DataFrame used by the shape-weight model for daily allocation.

        Returns
        -------
        DataFrame with columns ``[date, actual, roll_up_shop]``, one row
        per (calendar-day, shop), sorted by date.
        """
        if not self.connection:
            self.connect()

        table = self.config.get('daily_history_source.table',
                                'RNA_RCT_TMT_INVOICE_DATA_MART_5YEARS')
        dhs_database = self.config.get('daily_history_source.database', None)
        dhs_schema = self.config.get('daily_history_source.schema', None)
        date_col = self.config.get('daily_history_source.date_column',
                                   'ORD_OPENED_DT')
        amount_col = self.config.get('daily_history_source.amount_column',
                                     'LINE_TOTAL')
        segment_col = self.config.get('daily_history_source.segment_column',
                                      'ROLL_UP_SHOP')
        exclude_types = self.config.get('daily_history_source.exclude_line_types',
                                        ['COMMENT']) or []
        history_years = self.config.get('daily_history_source.history_years',
                                        self.config.get(
                                            'forecasting.daily_allocation.history_years', 3))
        # Optional end-date anchor for reproducible backtest runs.
        # null → CURRENT_DATE() (rolling window); set YYYY-MM-DD to freeze the
        # lookback window so the same data is returned on every run.
        as_of_end_date = self.config.get('daily_history_source.as_of_end_date', None)
        if as_of_end_date:
            date_anchor = f"DATE('{as_of_end_date}')"
            logger.info("Daily history: using fixed as_of_end_date=%s", as_of_end_date)
        else:
            date_anchor = "CURRENT_DATE()"

        # Fully qualify table name if database/schema provided
        fq_table = table
        if dhs_database and dhs_schema:
            fq_table = f"{dhs_database}.{dhs_schema}.{table}"
        elif dhs_schema:
            fq_table = f"{dhs_schema}.{table}"

        # Build exclusion clause
        type_filter = ''
        if exclude_types:
            quoted = ", ".join(f"'{t}'" for t in exclude_types)
            type_filter = f"AND (LINE_TYPE IS NULL OR LINE_TYPE NOT IN ({quoted}))"

        query = f"""
        SELECT
            DATE({date_col})      AS date,
            {segment_col}         AS roll_up_shop,
            SUM({amount_col})     AS actual
        FROM {fq_table}
        WHERE {date_col} >= DATEADD(year, -{history_years}, {date_anchor})
          AND {date_col} <= {date_anchor}
          AND {amount_col} IS NOT NULL
          {type_filter}
        GROUP BY DATE({date_col}), {segment_col}
        ORDER BY date, roll_up_shop
        """

        logger.info("Loading daily history from %s (last %d years)",
                     fq_table, history_years)
        logger.debug("Daily history query:\n%s", query)

        try:
            with self.connection.cursor() as cursor:
                cursor.execute(query)
                rows = cursor.fetchall()
                cols = [d[0] for d in cursor.description]
                df = pd.DataFrame(rows, columns=cols)

            # Normalise column names to lower-case
            df.columns = [c.lower() for c in df.columns]

            # Coerce types
            df['date'] = pd.to_datetime(df['date'])
            df['actual'] = pd.to_numeric(df['actual'], errors='coerce')
            df['roll_up_shop'] = df['roll_up_shop'].astype(str)

            # Coerce decimal.Decimal if returned by the driver
            import decimal as _decimal
            for col in df.columns:
                if df[col].dtype == object and len(df) > 0:
                    sample = df[col].dropna().head(5)
                    if len(sample) > 0 and isinstance(sample.iloc[0], _decimal.Decimal):
                        df[col] = df[col].astype(float)

            n_shops = df['roll_up_shop'].nunique()
            n_days = df['date'].nunique()
            logger.info(
                "Daily history loaded: %d rows, %d shops, %d distinct days (%s to %s)",
                len(df), n_shops, n_days,
                df['date'].min().strftime('%Y-%m-%d') if len(df) else 'N/A',
                df['date'].max().strftime('%Y-%m-%d') if len(df) else 'N/A',
            )
            return df

        except Exception as e:
            logger.error("Failed to load daily history: %s", e)
            raise

    def load_data(self, start_date: Optional[str] = None, 
                  end_date: Optional[str] = None) -> pd.DataFrame:
        """
        Load data from Snowflake with delta loading capability
        
        Args:
            start_date: Optional start date for data filtering (YYYY-MM-DD)
            end_date: Optional end date for data filtering (YYYY-MM-DD)
            
        Returns:
            DataFrame with loaded data
        """
        if not self.connection:
            self.connect()
        
        table_name = self.config.get('data_source.table')
        date_column = self.config.get('data_source.date_column')
        batch_size = self.config.get('delta_loading.batch_size', 10000)
        date_format = self.config.get('data_source.date_format', 'default')
        measure_column = self.config.get('data_source.measure_column')
        measure_value = self.config.get('data_source.measure_value')
        
        # Helper to quote identifiers with spaces
        def quote_identifier(col_name):
            if ' ' in col_name or col_name.upper() != col_name:
                return f'"{col_name}"'
            return col_name
        
        quoted_date_col = quote_identifier(date_column)
        date_expr = quoted_date_col
        if date_format == 'year_period':
            date_expr = f"TO_DATE({quoted_date_col}, 'YYYY/MM')"

        quoted_measure_col = quote_identifier(measure_column) if measure_column else None
        
        # Build base query
        base_query = f"""
        SELECT *
        FROM {table_name}
        """
        
        # Add date filtering for delta loading
        conditions = []
        
        if self.config.get('delta_loading.enabled') and not start_date:
            last_checkpoint = self.get_last_checkpoint()
            if last_checkpoint:
                if date_format == 'year_period':
                    conditions.append(f"{date_expr} > '{last_checkpoint}'")
                else:
                    # Add buffer to avoid missing records due to late updates
                    buffer_hours = 2
                    checkpoint_with_buffer = last_checkpoint - timedelta(hours=buffer_hours)
                    conditions.append(f"{date_expr} > '{checkpoint_with_buffer}'")
        
        if start_date:
            conditions.append(f"{date_expr} >= '{start_date}'")
        
        if end_date:
            conditions.append(f"{date_expr} <= '{end_date}'")

        if quoted_measure_col and measure_value:
            conditions.append(f"{quoted_measure_col} = '{measure_value}'")

        # Apply additional column-level filters from config
        extra_filters = self.config.get('data_source.filters', {})
        if extra_filters and isinstance(extra_filters, dict):
            for col_name, col_value in extra_filters.items():
                quoted_col = quote_identifier(col_name)
                conditions.append(f"{quoted_col} = '{col_value}'")
                logger.info(f"Applied extra filter: {col_name} = '{col_value}'")

        # Construct final query
        if conditions:
            query = base_query + " WHERE " + " AND ".join(conditions)
        else:
            query = base_query
        
        query += f" ORDER BY {date_expr}"
        
        logger.info(f"Executing query: {query}")
        
        try:
            # Load data using SQLAlchemy engine when available; otherwise use cursor
            if self.engine is not None:
                if batch_size and batch_size > 0:
                    df_chunks = pd.read_sql(query, self.engine, chunksize=batch_size)
                    df = pd.concat(df_chunks, ignore_index=True)
                else:
                    df = pd.read_sql(query, self.engine)
            else:
                with self.connection.cursor() as cursor:
                    cursor.execute(query)
                    rows = cursor.fetchall()
                    cols = [d[0] for d in cursor.description]
                    df = pd.DataFrame(rows, columns=cols)
            
            logger.info(f"Loaded {len(df)} records from Snowflake")

            # Coerce decimal.Decimal columns to float64 so that
            # downstream numpy/pandas operations (quantile, multiply)
            # do not fail with TypeError: Decimal * float.
            import decimal as _decimal
            for col in df.columns:
                if df[col].dtype == object and len(df) > 0:
                    sample = df[col].dropna().iloc[:5] if len(df[col].dropna()) > 0 else pd.Series(dtype=object)
                    if len(sample) > 0 and isinstance(sample.iloc[0], _decimal.Decimal):
                        df[col] = df[col].astype(float)
                        logger.debug("Coerced Decimal column '%s' to float64", col)

            # Update checkpoint if delta loading is enabled
            if self.config.get('delta_loading.enabled') and len(df) > 0:
                max_date = df[date_column].max()
                if pd.notna(max_date):
                    self.update_checkpoint(max_date)
            
            return df
            
        except Exception as e:
            logger.error(f"Failed to load data: {e}")
            raise
    
    def get_data_summary(self) -> Dict[str, Any]:
        """
        Get summary statistics of the data source
        
        Returns:
            Dictionary with data summary information
        """
        if not self.connection:
            self.connect()
        
        table_name = self.config.get('data_source.table')
        date_column = self.config.get('data_source.date_column')
        amount_column = self.config.get('data_source.amount_column')
        key_columns = self.config.get('data_source.key_columns', [])
        measure_column = self.config.get('data_source.measure_column')
        measure_value = self.config.get('data_source.measure_value')

        # Quote identifiers that contain spaces/mixed case for Snowflake
        def q(name: str) -> str:
            if name is None:
                return ''
            return f'"{name}"' if any(ch in name for ch in [' ', '-']) or not name.isupper() else name

        date_expr = q(date_column)
        amount_expr = q(amount_column)
        group_expr = q(key_columns[0]) if key_columns else None
        measure_expr = q(measure_column) if measure_column else None

        where_clause = ""
        if measure_expr and measure_value:
            where_clause = f"WHERE {measure_expr} = '{measure_value}'"

        summary_query = f"""
        SELECT 
            COUNT(*) as total_records,
            MIN({date_expr}) as min_date,
            MAX({date_expr}) as max_date,
            {f'COUNT(DISTINCT {group_expr}) as unique_groups,' if group_expr else ''}
            SUM({amount_expr}) as total_amount,
            AVG({amount_expr}) as avg_amount
        FROM {table_name}
        {where_clause}
        """

        try:
            if self.engine is not None:
                result = pd.read_sql(summary_query, self.engine)
            else:
                with self.connection.cursor() as cursor:
                    cursor.execute(summary_query)
                    rows = cursor.fetchall()
                    cols = [d[0] for d in cursor.description]
                    result = pd.DataFrame(rows, columns=cols)

            # Normalize column names to lower for consistent dict access
            result.columns = [str(c).lower() for c in result.columns]
            summary = {
                'total_records': int(result.get('total_records', pd.Series([0])).iloc[0] or 0),
                'min_date': result.get('min_date', pd.Series([None])).iloc[0],
                'max_date': result.get('max_date', pd.Series([None])).iloc[0],
                'unique_groups': int(result.get('unique_groups', pd.Series([0])).iloc[0] or 0),
                'total_amount': float(result.get('total_amount', pd.Series([0.0])).iloc[0] or 0.0),
                'avg_amount': float(result.get('avg_amount', pd.Series([0.0])).iloc[0] or 0.0)
            }
            return summary
        except Exception as e:
            logger.error(f"Failed to get data summary: {e}")
            return {}

    def write_metrics_history(self, table_name: str, rows: List[Dict[str, Any]]):
        """Create/append rows to the metrics history table."""
        if not rows:
            return

        if not self.connection:
            self.connect()

        create_query = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            pipeline_timestamp TIMESTAMP,
            model_type STRING,
            forecast_periods NUMBER,
            forecast_start STRING,
            backtest_months NUMBER,
            validation_months NUMBER,
            data_loaded_records NUMBER,
            data_processed_records NUMBER,
            data_start STRING,
            data_end STRING,
            validation_mae FLOAT,
            validation_mape FLOAT,
            validation_r2 FLOAT,
            test_mae FLOAT,
            test_mape FLOAT,
            test_r2 FLOAT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
        """

        insert_query = f"""
        INSERT INTO {table_name} (
            pipeline_timestamp,
            model_type,
            forecast_periods,
            forecast_start,
            backtest_months,
            validation_months,
            data_loaded_records,
            data_processed_records,
            data_start,
            data_end,
            validation_mae,
            validation_mape,
            validation_r2,
            test_mae,
            test_mape,
            test_r2
        ) VALUES (
            %(pipeline_timestamp)s,
            %(model_type)s,
            %(forecast_periods)s,
            %(forecast_start)s,
            %(backtest_months)s,
            %(validation_months)s,
            %(data_loaded_records)s,
            %(data_processed_records)s,
            %(data_start)s,
            %(data_end)s,
            %(validation_mae)s,
            %(validation_mape)s,
            %(validation_r2)s,
            %(test_mae)s,
            %(test_mape)s,
            %(test_r2)s
        )
        """

        try:
            with self.connection.cursor() as cursor:
                cursor.execute(create_query)
                cursor.executemany(insert_query, rows)
            logger.info(f"Metrics history written to {table_name} ({len(rows)} rows)")
        except Exception as e:
            logger.error(f"Failed to write metrics history: {e}")
            raise
    
    def __enter__(self):
        """Context manager entry"""
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.disconnect()