-- Optional T-SQL reference for creating/seeding employees in a Fabric Warehouse.
-- For Lakehouse Delta tables, prefer the Spark notebook seed_sample_data() helper
-- in notebooks/upsert_employees.py (SQL analytics endpoint is read-oriented).

-- Example (Warehouse only — Lakehouse managed tables are created via Spark):
/*
CREATE TABLE dbo.employees (
    employee_id INT NOT NULL,
    name VARCHAR(200) NOT NULL,
    department VARCHAR(100) NOT NULL,
    salary INT NOT NULL,
    status VARCHAR(50) NOT NULL,
    created_at DATETIME2 NOT NULL,
    updated_at DATETIME2 NOT NULL
);
*/
