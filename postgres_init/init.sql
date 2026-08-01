-- =============================================================================
-- Initialisation de la Base de Données OLTP Source (PostgreSQL)
-- Projet : Enterprise Data Lakehouse & Pipeline ETL Automatisé
-- =============================================================================

-- Suppression des tables si elles existent déjà pour réinitialisation propre
DROP TABLE IF EXISTS orders CASCADE;
DROP TABLE IF EXISTS products CASCADE;
DROP TABLE IF EXISTS users CASCADE;

-- 1. Table des Utilisateurs
CREATE TABLE users (
    user_id SERIAL PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    email VARCHAR(100),
    city VARCHAR(50) NOT NULL,
    signup_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Table des Produits
CREATE TABLE products (
    product_id SERIAL PRIMARY KEY,
    product_name VARCHAR(100) NOT NULL,
    category VARCHAR(50) NOT NULL,
    price DECIMAL(10, 2) NOT NULL
);

-- 3. Table des Commandes (Transactions)
CREATE TABLE orders (
    order_id SERIAL PRIMARY KEY,
    user_id INT NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL,
    total_amount DECIMAL(10, 2) NOT NULL,
    order_status VARCHAR(20) NOT NULL,
    order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
    CONSTRAINT fk_product FOREIGN KEY (product_id) REFERENCES products(product_id) ON DELETE CASCADE
);

-- =============================================================================
-- Insertion de données de test synthétiques et réalistes
-- (Inclut volontairement des doublons et anomalies à nettoyer en Silver)
-- =============================================================================

-- Insertion dans USERS
INSERT INTO users (user_id, full_name, email, city, signup_date) VALUES
(1, 'Amine Benali', 'amine.benali@gmail.com', 'Casablanca', '2026-01-10 10:00:00'),
(2, 'Sarah Mansouri', 'sarah.m@yahoo.fr', 'Rabat', '2026-01-15 14:30:00'),
(3, 'Karim Tazi', 'k.tazi@outlook.com', 'Fès', '2026-02-01 09:15:00'),
(4, 'Youssef El Amrani', 'youssef.amrani@gmail.com', 'Tanger', '2026-02-20 18:45:00'),
(5, 'Hajar Chraibi', NULL, 'Marrakech', '2026-03-05 11:20:00'),
(6, 'Amine Benali', 'amine.benali@gmail.com', 'Casablanca', '2026-01-10 10:00:00'); -- Doublon intentionnel

-- Réinitialisation du séquentiel pour user_id
SELECT setval('users_user_id_seq', (SELECT MAX(user_id) FROM users));

-- Insertion dans PRODUCTS
INSERT INTO products (product_id, product_name, category, price) VALUES
(1, 'PC Portable Pro 15', 'Electronique', 8500.00),
(2, 'Smartphone 5G', 'Electronique', 4200.00),
(3, 'Ecran 27 pouces 4K', 'Informatique', 1800.00),
(4, 'Souris Ergonomique', 'Accessoires', 150.00),
(5, 'Clavier Mécanique RGB', 'Accessoires', 450.00),
(6, 'Produit Défectueux Test', 'Accessoires', -100.00); -- Prix négatif pour tester le filtre Silver

-- Réinitialisation du séquentiel pour product_id
SELECT setval('products_product_id_seq', (SELECT MAX(product_id) FROM products));

-- Insertion dans ORDERS
INSERT INTO orders (order_id, user_id, product_id, quantity, total_amount, order_status, order_date) VALUES
(1, 1, 1, 1, 8500.00, 'DELIVERED', '2026-04-01 10:15:00'),
(2, 2, 2, 1, 4200.00, 'DELIVERED', '2026-04-02 11:00:00'),
(3, 3, 4, 2, 300.00, 'COMPLETED', '2026-04-03 16:20:00'),
(4, 1, 3, 1, 1800.00, 'SHIPPED', '2026-04-05 09:30:00'),
(5, 4, 5, 1, 450.00, 'CANCELLED', '2026-04-06 14:10:00'),
(6, 5, 2, 1, 4200.00, 'PENDING', '2026-04-10 12:00:00'),
(7, 1, 1, 1, 8500.00, 'DELIVERED', '2026-04-01 10:15:00'), -- Doublon de transaction
(8, 2, 6, 1, -100.00, 'INVALID', '2026-04-11 15:00:00'); -- Commande invalide pour test Silver

-- Réinitialisation du séquentiel pour order_id
SELECT setval('orders_order_id_seq', (SELECT MAX(order_id) FROM orders));
