"""
Consolidated Transaction Processing Models for WeGive Sync

This module consolidates the transaction processing logic from:
1. scripts/extract_transactions.py (clean structure)  
2. scripts/sync_txns.sh embedded Python (production NULL handling fixes)

Provides unified Pydantic models and processing functions with comprehensive
NULL handling and data validation.
"""

from datetime import datetime
from typing import List, Optional, Dict, Any, Union
from pydantic import BaseModel, Field, validator
import json


class DonorModel(BaseModel):
    """WeGive donor information with proper NULL handling."""
    
    id: Optional[int] = None
    name: Optional[str] = None
    type: Optional[str] = None  # 'individual', 'company', etc.

    class Config:
        # Allow None values to pass through validation
        validate_assignment = True
        use_enum_values = True


class PaymentSourceModel(BaseModel):
    """WeGive payment source information with comprehensive NULL handling."""
    
    id: Optional[int] = None
    type: Optional[str] = None  # 'card', 'bank', 'organization', etc.
    name: Optional[str] = None
    email: Optional[str] = None
    created_at: Optional[str] = None
    last_four: Optional[str] = None
    issuer: Optional[str] = None  # 'visa', 'mastercard', 'discover', 'amex'
    expiration: Optional[str] = None
    expires_at: Optional[str] = None
    zip_code: Optional[str] = None
    
    # Additional fields that may be present
    owner_type: Optional[str] = None
    owner_id: Optional[int] = None
    has_vgs_tokens: Optional[bool] = None
    primary: Optional[bool] = None
    last_activity: Optional[str] = None
    total_charged: Optional[str] = None
    charges: Optional[int] = None
    plaid_token: Optional[bool] = None
    institution_number: Optional[str] = None
    transit_number: Optional[str] = None
    bank_account_type: Optional[str] = None
    mandate_acceptance: Optional[bool] = None

    class Config:
        validate_assignment = True
        use_enum_values = True


class FundModel(BaseModel):
    """WeGive fund information with proper NULL handling."""
    
    id: Optional[int] = None
    name: Optional[str] = None
    code: Optional[str] = None
    salesforce_id: Optional[str] = None
    organization_id: Optional[int] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    description: Optional[str] = None
    active: Optional[int] = None
    is_tax_deductible: Optional[int] = None

    class Config:
        validate_assignment = True
        use_enum_values = True


class TransactionModel(BaseModel):
    """Main transaction model combining all components with robust NULL handling."""
    
    # Core transaction fields
    id: Optional[int] = None
    name: Optional[str] = None
    date: Optional[str] = None
    created_at: Optional[str] = None
    amount: Optional[float] = None
    fee: Optional[float] = None
    cover_fees: Optional[Union[int, bool]] = None
    status: Optional[str] = None
    is_tax_deductible: Optional[Union[int, bool]] = None
    description: Optional[str] = None
    source_type: Optional[str] = None
    
    # Scheduled donation fields
    scheduled_donation_id: Optional[int] = None
    scheduled_donation_iteration: Optional[int] = None
    
    # Tribute fields
    tribute: Optional[Union[int, bool]] = None
    tribute_name: Optional[str] = None
    
    # Related models
    donor: Optional[DonorModel] = None
    source: Optional[PaymentSourceModel] = None
    fund: Optional[FundModel] = None
    
    # Additional fields
    anonymous: Optional[int] = None
    campaign: Optional[str] = None
    fundraiser_id: Optional[int] = None
    fundraiser_name: Optional[str] = None
    fundraiser_slug: Optional[str] = None
    is_test: Optional[int] = None
    tracking_url: Optional[str] = None
    campaign_id: Optional[int] = None
    
    @validator('cover_fees', 'is_tax_deductible', 'tribute', pre=True)
    def convert_boolean_to_int(cls, v):
        """Convert boolean values to integers for MySQL compatibility."""
        if isinstance(v, bool):
            return 1 if v else 0
        return v
    
    @validator('donor', pre=True)
    def validate_donor(cls, v):
        """Ensure donor is properly validated or None."""
        if v is None or (isinstance(v, dict) and not v):
            return None
        return v if isinstance(v, DonorModel) else DonorModel(**v)
    
    @validator('source', pre=True) 
    def validate_source(cls, v):
        """Ensure source is properly validated or None."""
        if v is None or (isinstance(v, dict) and not v):
            return None
        return v if isinstance(v, PaymentSourceModel) else PaymentSourceModel(**v)
    
    @validator('fund', pre=True)
    def validate_fund(cls, v):
        """Ensure fund is properly validated or None."""
        if v is None or (isinstance(v, dict) and not v):
            return None
        return v if isinstance(v, FundModel) else FundModel(**v)

    class Config:
        validate_assignment = True
        use_enum_values = True


def safe_get(obj: Dict[str, Any], *keys, default=None) -> Any:
    """
    Safely navigate nested dictionaries, returning default if any key is None or missing.
    
    Args:
        obj: The dictionary to navigate
        *keys: The keys to traverse
        default: The default value to return if navigation fails
        
    Returns:
        The value at the nested key path, or default if not found
    """
    current = obj
    for key in keys:
        if not isinstance(current, dict) or key not in current or current[key] is None:
            return default
        current = current[key]
    return current


def escape_sql_string(value: Any) -> str:
    """
    Escape single quotes in SQL strings and handle NULL values.
    
    Args:
        value: The value to escape for SQL
        
    Returns:
        SQL-safe string representation
    """
    if value is None:
        return 'NULL'
    if isinstance(value, str):
        return f"'{value.replace('\'', '\'\'')}'"
    return str(value)


def format_mysql_datetime(iso_string: Optional[str]) -> str:
    """
    Convert ISO datetime string to MySQL format.
    
    Args:
        iso_string: ISO format datetime string
        
    Returns:
        MySQL formatted datetime string or 'NULL'
    """
    if not iso_string:
        return 'NULL'
    try:
        # Handle both Z suffix and timezone offsets
        if iso_string.endswith('Z'):
            dt = datetime.fromisoformat(iso_string.replace('Z', '+00:00'))
        else:
            dt = datetime.fromisoformat(iso_string)
        return f"'{dt.strftime('%Y-%m-%d %H:%M:%S')}'"
    except (ValueError, AttributeError):
        return 'NULL'


def convert_datetime_simple(dt_str: Optional[str]) -> Optional[str]:
    """
    Simple datetime conversion for embedding in SQL (used by sync_txns.sh approach).
    
    Args:
        dt_str: ISO format datetime string
        
    Returns:
        MySQL compatible datetime string or None
    """
    if dt_str:
        # Convert from ISO format to MySQL datetime
        return dt_str.replace('T', ' ').replace('Z', '').split('.')[0]
    return None


def sql_val(val: Any) -> str:
    """
    Format values for SQL insertion (sync_txns.sh approach).
    
    Args:
        val: The value to format
        
    Returns:
        SQL-formatted string
    """
    if val is None:
        return 'NULL'
    elif isinstance(val, str):
        return "'" + val.replace("'", "''") + "'"
    else:
        return str(val)


def process_wegive_transactions(api_response: Dict[str, Any]) -> List[TransactionModel]:
    """
    Convert WeGive API response to validated transaction models.
    
    Args:
        api_response: The raw API response from WeGive
        
    Returns:
        List of validated TransactionModel instances
        
    Raises:
        ValueError: If API response format is invalid
    """
    if not isinstance(api_response, dict):
        raise ValueError("API response must be a dictionary")
    
    transactions_data = api_response.get('data', [])
    if not isinstance(transactions_data, list):
        raise ValueError("API response 'data' field must be a list")
    
    transactions = []
    for tx_data in transactions_data:
        try:
            # Create and validate the transaction model
            transaction = TransactionModel(**tx_data)
            transactions.append(transaction)
        except Exception as e:
            # Log the error but continue processing other transactions
            print(f"Warning: Failed to process transaction {tx_data.get('id', 'unknown')}: {e}")
            continue
    
    return transactions


def generate_mysql_insert_statements(transactions: List[TransactionModel], 
                                    use_simple_datetime: bool = False) -> List[str]:
    """
    Generate MySQL INSERT statements from transaction models.
    
    Args:
        transactions: List of validated TransactionModel instances
        use_simple_datetime: If True, use simple datetime conversion (sync_txns.sh style)
                           If False, use comprehensive datetime formatting (extract_transactions.py style)
        
    Returns:
        List of SQL INSERT statement strings
    """
    insert_statements = []
    
    for transaction in transactions:
        # Choose datetime formatting approach
        if use_simple_datetime:
            # sync_txns.sh approach
            date_val = sql_val(convert_datetime_simple(transaction.date))
            created_at_val = sql_val(convert_datetime_simple(transaction.created_at))
            pmt_src_created_at_val = sql_val(convert_datetime_simple(
                transaction.source.created_at if transaction.source else None
            ))
            pmt_src_exp_at_val = sql_val(convert_datetime_simple(
                transaction.source.expires_at if transaction.source else None
            ))
        else:
            # extract_transactions.py approach  
            date_val = format_mysql_datetime(transaction.date)
            created_at_val = format_mysql_datetime(transaction.created_at)
            pmt_src_created_at_val = format_mysql_datetime(
                transaction.source.created_at if transaction.source else None
            )
            pmt_src_exp_at_val = format_mysql_datetime(
                transaction.source.expires_at if transaction.source else None
            )
        
        # Extract values with proper NULL handling
        wegive_transaction_id = transaction.id
        name = transaction.name
        amount = transaction.amount
        fee = transaction.fee
        cover_fees = transaction.cover_fees
        status = transaction.status
        is_tax_deductible = transaction.is_tax_deductible
        description = transaction.description
        source_type = transaction.source_type
        
        # Donor fields
        donor_name = transaction.donor.name if transaction.donor else None
        donor_id = transaction.donor.id if transaction.donor else None
        donor_type = transaction.donor.type if transaction.donor else None
        
        # Payment source fields
        pmt_src_id = transaction.source.id if transaction.source else None
        pmt_src_type = transaction.source.type if transaction.source else None
        pmt_src_name = transaction.source.name if transaction.source else None
        pmt_src_email = transaction.source.email if transaction.source else None
        pmt_src_last_four = transaction.source.last_four if transaction.source else None
        pmt_src_issuer = transaction.source.issuer if transaction.source else None
        pmt_src_exp = transaction.source.expiration if transaction.source else None
        pmt_src_zip = transaction.source.zip_code if transaction.source else None
        
        # Fund fields
        wegive_fund_id = transaction.fund.id if transaction.fund else None
        fund_code = transaction.fund.code if transaction.fund else None
        fund_name = transaction.fund.name if transaction.fund else None
        fund_salesforce_id = transaction.fund.salesforce_id if transaction.fund else None
        
        # Scheduled donation fields
        sched_donation_id = transaction.scheduled_donation_id
        sched_donation_iteration = transaction.scheduled_donation_iteration
        
        # Tribute fields
        tribute = transaction.tribute
        tribute_name = transaction.tribute_name
        
        # View field (hardcoded as 'active' based on sync_txns.sh)
        view = 'active'
        
        # Generate INSERT statement using escape_sql_string approach (extract_transactions.py style)
        if not use_simple_datetime:
            insert_sql = f"""INSERT INTO wg_staging_transactions (
    wegive_transaction_id, Name, Date, CreatedAt, Amount, Fee, CoverFees, Status, 
    IsTaxDeductible, Description, SourceType, DonorName, DonorID, DonorType, 
    PmtSrcId, PmtSrcType, PmtSrcName, PmtSrcCreatedAt, PmtSrcEmail, PmtSrcLastFour, 
    PmtSrcIssuer, PmtSrcExp, PmtSrcExpAt, PmtSrcZip, WeGiveFundId, FundCode, 
    FundName, FundSalesforceID, SchedDonationId, SchedDonationIteration, 
    Tribute, TributeName, View
) VALUES (
    {wegive_transaction_id if wegive_transaction_id is not None else 'NULL'},
    {escape_sql_string(name)},
    {date_val},
    {created_at_val},
    {amount if amount is not None else 'NULL'},
    {fee if fee is not None else 'NULL'},
    {cover_fees if cover_fees is not None else 'NULL'},
    {escape_sql_string(status)},
    {is_tax_deductible if is_tax_deductible is not None else 'NULL'},
    {escape_sql_string(description)},
    {escape_sql_string(source_type)},
    {escape_sql_string(donor_name)},
    {donor_id if donor_id is not None else 'NULL'},
    {escape_sql_string(donor_type)},
    {pmt_src_id if pmt_src_id is not None else 'NULL'},
    {escape_sql_string(pmt_src_type)},
    {escape_sql_string(pmt_src_name)},
    {pmt_src_created_at_val},
    {escape_sql_string(pmt_src_email)},
    {escape_sql_string(pmt_src_last_four)},
    {escape_sql_string(pmt_src_issuer)},
    {escape_sql_string(pmt_src_exp)},
    {pmt_src_exp_at_val},
    {escape_sql_string(pmt_src_zip)},
    {wegive_fund_id if wegive_fund_id is not None else 'NULL'},
    {escape_sql_string(fund_code)},
    {escape_sql_string(fund_name)},
    {escape_sql_string(fund_salesforce_id)},
    {sched_donation_id if sched_donation_id is not None else 'NULL'},
    {sched_donation_iteration if sched_donation_iteration is not None else 'NULL'},
    {tribute if tribute is not None else 'NULL'},
    {escape_sql_string(tribute_name)},
    {escape_sql_string(view)}
);"""
        else:
            # sync_txns.sh approach using sql_val function
            insert_sql = f"""INSERT INTO wg_staging_transactions (
            wegive_transaction_id, Name, Date, CreatedAt, Amount, Fee, CoverFees, Status,
            IsTaxDeductible, Description, SourceType, DonorName, DonorID, DonorType,
            PmtSrcId, PmtSrcType, PmtSrcName, PmtSrcCreatedAt, PmtSrcEmail, PmtSrcLastFour,
            PmtSrcIssuer, PmtSrcExp, PmtSrcExpAt, PmtSrcZip, WeGiveFundId, FundCode,
            FundName, FundSalesforceID, SchedDonationId, SchedDonationIteration,
            Tribute, TributeName, View
        ) VALUES (
            {sql_val(wegive_transaction_id)},
            {sql_val(name)},
            {date_val},
            {created_at_val},
            {sql_val(amount)},
            {sql_val(fee)},
            {sql_val(1 if cover_fees else 0)},
            {sql_val(status)},
            {sql_val(1 if is_tax_deductible else 0)},
            {sql_val(description)},
            {sql_val(source_type)},
            {sql_val(donor_name)},
            {sql_val(donor_id)},
            {sql_val(donor_type)},
            {sql_val(pmt_src_id)},
            {sql_val(pmt_src_type)},
            {sql_val(pmt_src_name)},
            {pmt_src_created_at_val},
            {sql_val(pmt_src_email)},
            {sql_val(pmt_src_last_four)},
            {sql_val(pmt_src_issuer)},
            {sql_val(pmt_src_exp)},
            {pmt_src_exp_at_val},
            {sql_val(pmt_src_zip)},
            {sql_val(wegive_fund_id)},
            {sql_val(fund_code)},
            {sql_val(fund_name)},
            {sql_val(fund_salesforce_id)},
            {sql_val(sched_donation_id)},
            {sql_val(sched_donation_iteration)},
            {sql_val(tribute)},
            {sql_val(tribute_name)},
            'active'
        );"""
        
        insert_statements.append(insert_sql)
    
    return insert_statements


def process_transactions_from_file(json_file_path: str, 
                                 use_simple_datetime: bool = False) -> List[str]:
    """
    Process transactions from a JSON file and return SQL INSERT statements.
    
    Args:
        json_file_path: Path to the JSON file containing transaction data
        use_simple_datetime: Whether to use simple datetime conversion
        
    Returns:
        List of SQL INSERT statement strings
        
    Raises:
        FileNotFoundError: If the JSON file doesn't exist
        json.JSONDecodeError: If the JSON file is malformed
        ValueError: If the API response format is invalid
    """
    with open(json_file_path, 'r') as f:
        api_response = json.load(f)
    
    transactions = process_wegive_transactions(api_response)
    return generate_mysql_insert_statements(transactions, use_simple_datetime)


# Convenience functions for backward compatibility with existing scripts
def generate_insert_statements_extract_style(json_file_path: str) -> None:
    """Generate INSERT statements using extract_transactions.py style formatting."""
    statements = process_transactions_from_file(json_file_path, use_simple_datetime=False)
    
    print(f"-- Found {len(statements)} transactions")
    print(f"-- Generated on: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("")
    
    for statement in statements:
        print(statement)
        print()


def generate_insert_statements_sync_style(api_response: Dict[str, Any]) -> List[str]:
    """Generate INSERT statements using sync_txns.sh style formatting."""
    transactions = process_wegive_transactions(api_response)
    return generate_mysql_insert_statements(transactions, use_simple_datetime=True)