from decimal import Decimal, ROUND_HALF_UP
import pandas as pd
import pyarrow as pa
import jaydebeapi
import jpype

def create_database_connection(host, port, username, password, driver_path):
    """Create and return a database connection"""
    conn = jaydebeapi.connect(
        'com.fisglobal.apex.JDBCDriver.ApexDriver',
        f'jdbc:apex://{host}:{port}',
        [username, password],
        driver_path
    )
    return conn

def convert_sql_value(rs, col_info, col_index, i, handlers):
    """Convert SQL value to Python type"""
    sql_type = int(col_info[col_index][1])
    return handlers.get(sql_type, _unhandled)(rs, i)

def _unhandled(rs, i):
    """Fallback for SQL types with no specific handler: return the value as a string"""
    obj = rs.getObject(i)
    return None if obj is None else str(obj)

def _formatted_number(rs, i):
    """Read a number the Apex driver returns as a formatted string such as '1,234.56'.

    Returns an exact Decimal (not a float, which cannot hold most decimal fractions
    exactly), or None for NULL or an empty string."""
    s = rs.getString(i)
    if s is None:
        return None
    s = str(s).replace(",", "").strip()
    return Decimal(s) if s else None

def build_type_handlers():
    """Map java.sql.Types codes to functions that read a column value as a Python type.

    The codes are looked up by name from java.sql.Types, so the JVM must already be
    running (i.e. call this after jaydebeapi.connect)."""
    Types = jpype.JClass("java.sql.Types")
    return {
        int(Types.VARCHAR):     lambda rs, i: rs.getString(i),
        int(Types.INTEGER):     lambda rs, i: rs.getInt(i),
        int(Types.SMALLINT):    lambda rs, i: rs.getInt(i),
        int(Types.DECIMAL):     _formatted_number,
        int(Types.FLOAT):       _formatted_number,
        int(Types.DATE):        lambda rs, i: str(rs.getObject(i)),
        int(Types.TIME):        lambda rs, i: str(rs.getObject(i)),
        int(Types.TIMESTAMP):   lambda rs, i: str(rs.getObject(i)),
        int(Types.BIT):         lambda rs, i: rs.getBoolean(i),
        int(Types.BIGINT):      lambda rs, i: rs.getInt(i),
        int(Types.LONGVARCHAR): lambda rs, i: rs.getString(i),
    }

def get_column_metadata(result_set):
    """Extract column metadata from result set"""
    meta = result_set.getMetaData()
    col_count = meta.getColumnCount()
    col_info = []
    
    for i in range(1, col_count + 1):
        name = meta.getColumnLabel(i)
        sql_type = meta.getColumnType(i)
        col_info.append((name, sql_type))
    
    return col_info 

def execute_query(cursor, query):
    """Execute query and return result set"""
    cursor.execute(query)
    return cursor._rs

def fetch_rows(result_set, col_info, handlers):
    """Fetch all rows from result set"""
    rows = []
    col_count = len(col_info)

    while result_set.next():
        row = []
        for i in range(1, col_count + 1):
            py_val = convert_sql_value(result_set, col_info, i-1, i, handlers)
            row.append(py_val)
        rows.append(row)

    return rows
    
def main():    
    print("About to create a JDBC connection...")
    
    # Connect to JDBC server
    # host, port, username, password, driver_path        
    conn = create_database_connection(
        'servername',
        '12345',
        'username',
        'password',
        '/path/to/jdbcdriver/JDBCDriver-10.5-jdk17-with-dependencies.jar'
    )
    
    print("JDBC connection created")
    
    # Create cursor
    curs = conn.cursor()   
  
    try:         
        print("About to execute a JDBC trade query...")
        
        # Execute query and get results                
        #Params:
        #Set everything to <all> apart from currency
        jdbcquery = "call Trade('<all>','EUR','<all>','<all>','<all>','<all>','<all>',null,false,false,false,false,false,false,false,false)"
        rs = execute_query(curs, jdbcquery)
        
        print("Query completed, about to get output column details")

        #Get column metadata
        col_info = get_column_metadata(rs)
        
        print("Column details retrieved, about to process rows")
        
        # Get data and create DataFrame (handlers need the JVM, which connect() started)
        handlers = build_type_handlers()
        rows = fetch_rows(rs, col_info, handlers)

        print("Rows processed, about to create DataFrame")

        # Columns read by _formatted_number hold Decimals; keep them exact in the DataFrame
        decimal_columns = [name for name, sql_type in col_info
                           if handlers.get(int(sql_type)) is _formatted_number]
        df = create_dataframe(rows, col_info, decimal_columns)

        print("DataFrame created, about to calculate statistics")

        # Calculate and print trade volume statistics
        stats = calculate_repo_statistics(df, currency='EUR')  # match the 'EUR' in the Trade call above
        print(f"Repo daily volume, last 10 days incl. today=\n{format_amounts(stats['daily_volume'])}")
        print(f"Repo monthly volume, last 10 months incl. this month=\n{format_amounts(stats['monthly_volume'])}")
        print(f"Top 10 Repo daily volume=\n{format_amounts(stats['daily_top10'])}")
        print(f"Top 10 Repo monthly volume=\n{format_amounts(stats['monthly_top10'])}")
        print(f"Top 10 Counterparties by start cash=\n{format_amounts(stats['top10_counterparties'])}")
        
    finally:
        # Clean up
        curs.close()
        conn.close()

def create_dataframe(rows, col_info, decimal_columns=()):
    """Create pandas DataFrame from rows and column info.

    Columns named in decimal_columns hold Decimal values and are stored as an Arrow
    decimal type, so sums stay exact and run vectorised instead of as Python objects."""
    headers = [col[0] for col in col_info]
    df = pd.DataFrame(rows, columns=headers)
    for name in decimal_columns:
        df[name] = df[name].astype(_decimal_dtype(df[name]))
    return df

def _decimal_dtype(values):
    """Return a Arrow decimal128 type wide enough for every value in `values` without rounding.

    The scale is the most decimal places any value should have; Arrow refuses to store a value
    that would need rounding to fit. Precision 38 leaves 38 - scale integer digits."""
    scale = max((max(0, -v.as_tuple().exponent) for v in values.dropna()), default=2)
    return pd.ArrowDtype(pa.decimal128(38, scale))

def format_amounts(series, places=2):
    """Format a Series of Decimal amounts as strings like '1,234.57', rounding half up
    (2.675 -> 2.68) rather than Python's default round-half-even."""
    quantum = Decimal(1).scaleb(-places)
    return series.map(lambda v: None if pd.isna(v) else f"{v.quantize(quantum, ROUND_HALF_UP):,.{places}f}")

def calculate_repo_statistics(df, repo_type='REP', currency='EUR', days=10, months=10, as_of=None):
    """Calculate repo trade statistics.

    daily_volume and monthly_volume cover the last `days` days and `months` months up to and
    including `as_of` (default: today), with 0 where no trades started. The top-10 figures
    use every trade returned by the query."""
    repo_df = df[
        (df['Type'] == repo_type) &
        (df['Ccy'] == currency)
    ].copy()

    # Normalise to midnight so trades starting on the same day group together
    repo_df['StartDate'] = pd.to_datetime(repo_df['StartDate']).dt.normalize()
    as_of = pd.Timestamp.today().normalize() if as_of is None else pd.Timestamp(as_of).normalize()

    # Volumes over the whole history
    all_daily = repo_df.groupby('StartDate')['StartCash'].sum()
    all_monthly = repo_df.groupby(repo_df['StartDate'].dt.to_period('M'))['StartCash'].sum()

    # Last N days / months, today and this month included; 0 where nothing started; newest first
    last_days = pd.date_range(end=as_of, periods=days, freq='D', name='StartDate')
    last_months = pd.period_range(end=as_of.to_period('M'), periods=months, freq='M', name='StartMonth')
    daily_volume = all_daily.reindex(last_days, fill_value=Decimal(0)).sort_index(ascending=False)
    monthly_volume = all_monthly.reindex(last_months, fill_value=Decimal(0)).sort_index(ascending=False)

    # Calculate top 10s (whole history)
    daily_top10 = all_daily.sort_values(ascending=False).head(10)
    monthly_top10 = all_monthly.sort_values(ascending=False).head(10)
    top10_counterparties = repo_df.groupby('Counterparty')['StartCash'].sum().sort_values(ascending=False).head(10)
    
    return {
        'daily_volume': daily_volume,
        'monthly_volume': monthly_volume,
        'daily_top10': daily_top10,
        'monthly_top10': monthly_top10,
        'top10_counterparties': top10_counterparties
    }

if __name__ == "__main__":
    main()
