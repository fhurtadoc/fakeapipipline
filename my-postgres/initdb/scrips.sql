Ref fk_facts_id_cart_carts {
	facts.id_cart > carts.id [ delete: no action, update: no action ]
}

Ref fk_facts_userId_users {
	facts.userId > users.id [ delete: no action, update: no action ]
}

Ref fk_facts_id_product_products {
	facts.id_product > products.id [ delete: no action, update: no action ]
}