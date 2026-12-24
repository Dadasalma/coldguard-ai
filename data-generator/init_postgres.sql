CREATE TABLE carriers (
    carrier_id VARCHAR(20) PRIMARY KEY,
    carrier_name VARCHAR(100) NOT NULL,
    sla_tier VARCHAR(20) NOT NULL,
    base_city VARCHAR(50) NOT NULL
);

CREATE TABLE drivers (
    driver_id VARCHAR(20) PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    phone VARCHAR(30) NOT NULL,
    cin_number VARCHAR(20) NOT NULL,
    carrier_id VARCHAR(20) REFERENCES carriers(carrier_id)
);

CREATE TABLE products (
    product_id VARCHAR(20) PRIMARY KEY,
    product_name VARCHAR(100) NOT NULL,
    category VARCHAR(50) NOT NULL,
    min_temp_c DOUBLE PRECISION NOT NULL,
    max_temp_c DOUBLE PRECISION NOT NULL,
    unit_value_mad DOUBLE PRECISION NOT NULL,
    thermal_sensitivity DOUBLE PRECISION NOT NULL
);

CREATE TABLE trucks (
    truck_id VARCHAR(20) PRIMARY KEY,
    plate_number VARCHAR(25) NOT NULL,
    carrier_id VARCHAR(20) REFERENCES carriers(carrier_id),
    reefer_model VARCHAR(50) NOT NULL,
    reefer_age_years INT NOT NULL
);

CREATE TABLE shipments (
    shipment_id VARCHAR(30) PRIMARY KEY,
    truck_id VARCHAR(20) REFERENCES trucks(truck_id),
    driver_id VARCHAR(20) REFERENCES drivers(driver_id),
    product_id VARCHAR(20) REFERENCES products(product_id),
    origin_city VARCHAR(50) NOT NULL,
    destination_port VARCHAR(50) NOT NULL,
    cargo_weight_kg DOUBLE PRECISION NOT NULL,
    cargo_value_mad DOUBLE PRECISION NOT NULL,
    status VARCHAR(20) NOT NULL,
    departure_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO carriers VALUES
('CAR-01', 'Atlas Frigo Express', 'GOLD', 'Agadir'),
('CAR-02', 'TangerMed Cold Logistics', 'GOLD', 'Tanger'),
('CAR-03', 'Souss TransFroid', 'SILVER', 'Agadir'),
('CAR-04', 'Maghreb PharmaLine', 'PLATINUM', 'Casablanca');

INSERT INTO drivers VALUES
('DRV-101', 'Youssef Benali', '+212661123456', 'BK458921', 'CAR-01'),
('DRV-102', 'Karim El Mansouri', '+212662987654', 'JM784512', 'CAR-03'),
('DRV-103', 'Hassan Tazi', '+212663456789', 'AB963258', 'CAR-04'),
('DRV-104', 'Rachid Ouazzani', '+212664741852', 'K159753', 'CAR-02');

INSERT INTO products VALUES
('PRD-BERRY', 'Framboises & Myrtilles Export', 'Agri-Food', 2.0, 4.0, 45.0, 2.5),
('PRD-CITRUS', 'Clementines Nadorcott', 'Agri-Food', 4.0, 8.0, 12.0, 1.2),
('PRD-VACCINE', 'Insuline & Biologiques', 'Pharma', 2.0, 8.0, 850.0, 3.0),
('PRD-SEAFOOD', 'Poulpe Congele Export', 'Seafood', -22.0, -18.0, 95.0, 2.2);

INSERT INTO trucks VALUES
('TRUCK-MA-001', '12458-A-33', 'CAR-01', 'ThermoKing SLXi-300', 2),
('TRUCK-MA-042', '48920-B-33', 'CAR-03', 'Carrier Vector 1550', 7),
('TRUCK-MA-007', '77102-D-6',  'CAR-04', 'ThermoKing Advancer', 1),
('TRUCK-MA-019', '33019-A-40', 'CAR-02', 'Carrier Supra 1150', 4);

INSERT INTO shipments VALUES
('SHP-2026-001', 'TRUCK-MA-001', 'DRV-101', 'PRD-BERRY',   'Agadir',     'Tanger Med', 18000, 810000,  'IN_TRANSIT', NOW()),
('SHP-2026-002', 'TRUCK-MA-042', 'DRV-102', 'PRD-BERRY',   'Taroudant',  'Tanger Med', 16500, 742500,  'IN_TRANSIT', NOW()),
('SHP-2026-003', 'TRUCK-MA-007', 'DRV-103', 'PRD-VACCINE', 'Casablanca', 'Port Casa',  4000,  3400000, 'IN_TRANSIT', NOW()),
('SHP-2026-004', 'TRUCK-MA-019', 'DRV-104', 'PRD-CITRUS',  'Berkane',    'Nador West', 22000, 264000,  'IN_TRANSIT', NOW());
