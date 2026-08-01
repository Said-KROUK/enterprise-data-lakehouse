-- Suppression des tables si elles existent
DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS products;
DROP TABLE IF EXISTS users;

-- 1. Table Utilisateurs
CREATE TABLE users (
    user_id SERIAL PRIMARY KEY,
    full_name VARCHAR(100),
    email VARCHAR(100),
    city VARCHAR(50),
    signup_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Table Produits
CREATE TABLE products (
    product_id SERIAL PRIMARY KEY,
    product_name VARCHAR(100),
    category VARCHAR(50),
    price DECIMAL(10,2)
);

-- 3. Table Commandes (Transactions)
CREATE TABLE orders (
    order_id SERIAL PRIMARY KEY,
    user_id INT,
    product_id INT,
    quantity INT,
    total_amount DECIMAL(10,2),
    order_status VARCHAR(20),
    order_date TIMESTAMP
);

-- Population des Données Synthétiques
INSERT INTO users (full_name, email, city, signup_date) VALUES
('Amine Benali', 'amine.benali@gmail.com', 'Casablanca', '2026-01-10 10:00:00'),
('Sarah Mansouri', 'sarah.m@yahoo.fr', 'Rabat', '2026-01-15 14:30:00'),
('Karim Tazi', 'k.tazi@outlook.com', 'Fès', '2026-02-01 09:15:00'),
('Youssef El Amrani', 'youssef.amrani@gmail.com', 'Tanger', '2026-02-20 18:45:00'),
('Hajar Chraibi', NULL, 'Marrakech', '2026-03-05 11:20:00'), -- Email NULL volontaire
('Amine Benali', 'amine.benali@gmail.com', 'Casablanca', '2026-01-10 10:00:00'); -- Doublon volontaire

INSERT INTO products (product_name, category, price) VALUES
('PC Portable Pro', 'Electronique', 8500.00),
('Smartphone 5G', 'Electronique', 4200.00),
('Ecran 27 pouces', 'Informatique', 1800.00),
('Souris Sans Fil', 'Accessoires', 150.00),
('Clavier Mécanique', 'Accessoires', 450.00);

INSERT INTO orders (user_id, product_id, quantity, total_amount, order_status, order_date) VALUES
(1, 1, 1, 8500.00, 'DELIVERED', '2026-04-01 10:15:00'),
(2, 2, 1, 4200.00, 'DELIVERED', '2026-04-02 11:00:00'),
(3, 4, 2, 300.00, 'COMPLETED', '2026-04-03 16:20:00'),
(1, 3, 1, 1800.00, 'SHIPPED', '2026-04-05 09:30:00'),
(4, 5, 1, 450.00, 'CANCELLED', '2026-04-06 14:10:00'),
(5, 2, 1, 4200.00, 'PENDING', '2026-04-10 12:00:00'),
(1, 1, 1, 8500.00, 'DELIVERED', '2026-04-01 10:15:00'); -- Doublon de transaction