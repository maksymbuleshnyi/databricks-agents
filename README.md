# Customer & Product Review Agent Project

This project demonstrates a Databricks-based **agent system** for managing customers, products, and reviews, with integrated **vector search** for smart product retrieval.

---

## 🚀 Project Overview

- **Agent with Tools**: Provides helper functions for querying customer info and searching products.  
- **Vector Store Integration**: Product descriptions are embedded into a vector database for semantic search.  
- **Deployment**: Fully deployable in Databricks with Delta tables and Unity Catalog.  
- **CDF-enabled Tables**: All tables track changes for future indexing or analytics.

---

## 🗂️ Tables

All tables live in the `workspace.default` schema:

- `products` – product details and descriptions  
- `customers` – customer names and emails  
- `customer_last_review` – last reviewed product per customer, including rating and comment  

---

## 🔍 Agent Tools

### Lookup Customer Info
Returns a single string with the customer’s ID, email, and last viewed product:
```
SELECT workspace.default.lookup_customer_info('Alice Johnson');
```

### Product Search (Vector + Keyword)
Returns up to 5 relevant products based on keyword or vector similarity. Integrated with the vector store for semantic search:
```
SELECT * FROM workspace.default.product_description_search('laptop');
```
