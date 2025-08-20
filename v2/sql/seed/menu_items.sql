-- === MENU ITEMS (NIGERIAN STYLE) ===
-- Populate the menu for the restaurants with local dishes and prices.

-- Menu for 'Lush Dishes' (Classic Port Harcourt Cuisine)
INSERT INTO core.menu_items (restaurant_id, dish_name, description, price, image_url) VALUES
((SELECT id FROM core.restaurants WHERE restaurant_name = 'Lush Dishes'), 'Bole and Fish', 'Classic roasted plantain and spicy grilled tilapia, a Port Harcourt specialty.', 7500.00, 'images/bole_fish.jpg'),
((SELECT id FROM core.restaurants WHERE restaurant_name = 'Lush Dishes'), 'Onunu with Fresh Fish Pepper Soup', 'A special swallow of yam and plantain, served with a spicy catfish pepper soup.', 9000.00, 'images/onunu_peppersoup.jpg'),
((SELECT id FROM core.restaurants WHERE restaurant_name = 'Lush Dishes'), 'Native Soup with Goat Meat', 'A rich, seafood-based soup thickened with cocoyam, served with goat meat.', 8500.00, 'images/native_soup.jpg');

-- Menu for 'Celery Dishes' (Modern Nigerian Cuisine)
INSERT INTO core.menu_items (restaurant_id, dish_name, description, price, image_url) VALUES
((SELECT id FROM core.restaurants WHERE restaurant_name = 'Celery Dishes'), 'Jollof Rice with Grilled Prawns', 'Smoky party jollof rice served with jumbo grilled prawns and a side of coleslaw.', 12500.00, 'images/jollof_prawns.jpg'),
((SELECT id FROM core.restaurants WHERE restaurant_name = 'Celery Dishes'), 'Afang Soup with Seafood Platter', 'A flavorful vegetable soup served with a mix of crabs, snails, and periwinkles, with a choice of swallow.', 15000.00, 'images/afang_seafood.jpg'),
((SELECT id FROM core.restaurants WHERE restaurant_name = 'Celery Dishes'), 'Asun Risotto', 'A fusion dish combining creamy Italian risotto with spicy smoked goat meat (Asun).', 11000.00, 'images/asun_risotto.jpg');
