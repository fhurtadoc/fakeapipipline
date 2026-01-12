Table facts  {
	id_unique integer [ pk, increment, not null, unique ]
	id_cart integer
	userId integer
	id_product integer
	product_title varchar
	product_price varchar
	uc varchar
	product_category varchar
	product_image varchar
	"\"load_timestamp\": \"mocked-timestamp\"," timestamp

	indexes {
		(id_cart) [ name: 'facts_index_0' ]
	}
}