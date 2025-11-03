# Fabric Intelligence: Unified Analytics and Real-time RAG-based Review-Aware Product Recommendation
## Introduction
With the explosive growth of e-commerce, businesses increasingly depend on customer reviews to understand user satisfaction and improve their products. However, traditional recommendation systems largely depend on **quantitative indicators** such as **ratings**, **sales**, and **popularity scores**. While effective for basic personalization, these models overlook the **contextual richness** contained in **textual user reviews**—where customers express opinions about product features, usability, and satisfaction. 

By ignoring this unstructured yet **evidence-rich feedback**, such systems often produce recommendations that lack **explainability, transparency, and alignment with real customer sentiment**. In contrast, our approach leverages **authentic review evidence** as the foundation for reasoning and recommendation, ensuring that every suggestion is grounded in **what users actually say**, not just how they rate.

To address these limitations, **Fabric Intelligence** introduces a **RAG-based review-aware recommendation framework** that integrates natural language reasoning with structured product data. The system leverages a **lambda architecture** in which integrates both **streaming** and **historical** data into unified Lakehouse storage. After that, the raw Amazon Reviews are transformed into structured, **feature-level** and **product-level** insights, forming the foundation for a real-time Agentic RAG component capable of interpreting user queries and recommending products supported by both numerical evidence and review semantics.

In addition to recommendation, the platforms incorporates a **unified analytics layer**, which the end-to-end data pipeline follows the **Medallion Architecture** pattern. As a result, the gold layer is exported to **Power BI** for advanced visualization and performance monitoring. The analytical outputs not only power the AI agents but also enable deeper business insights across brands and categories.

Built entirely on the **Microsoft Fabric ecosystem**, the platform takes advantage of **Microsoft Azure Event Hubs** for streaming data ingestion and **schema validation**, **Fabric Lakehouse** for unified storage, **Spark** for transformations, **SQL Database** and **Eventhouse** to store structure SQL tables and **vector embeddings** respectively. This end-to-end integration eliminates complex infrastructure management, ensuring scalability, interoperability, and seamless data movement from ingestion to insight.
## Demo Project
[![Project demo](assets/thumbnail.png)](https://www.youtube.com/watch?v=RJmjvUC2BzA)

## High Level Architecture
![Architecture](assets/architecture.png)

## Project Objective
The objective of this project is to develop an **evidence-driven**, **review-aware product recommendation system** built on **Microsoft Fabric** that complements traditional analytics with intelligent reasoning.

While most recommendation systems rely solely on quantitative factors such as ratings or popularity, this project aims to leverage **authentic customer reviews** as the primary source of insight.

By extracting **categories** (e.g.*shampoo, perfume, body mist*) **feature-level sentiments** (e.g., *Gentleness, Moisturizing Effect, Scent Pleasantness*) and integrating them into a **unified analytics and RAG (Retrieval-Augmented Generation)** framework, the system transforms **raw customer reviews** into **actionable product intelligence**.

## Prequisites
### Raw Reviews and Metadata
**[Download Raw Reviews and Metadata JSON files](https://drive.google.com/drive/folders/1UdMrdF8jPW-BVy_DTMP3FqqFfHDzIaSF?usp=drive_link)**

### Avro Schema files
**[Download Avro Schema files for Reviews and Metadata](https://drive.google.com/drive/folders/14T8FE8kx64z4SF0bJuvBxq885I0QuULZ?usp=drive_link)**

### Category-Features JSON file
**[Download Category-Features JSON file](https://drive.google.com/file/d/1HR4W5XaC9DpR4ulAUIo-6j7CsdZ5bt0g/view?usp=drive_link)**


## Data Processing Pipeline
* [**Raw JSON Data**](https://amazon-reviews-2023.github.io)
    - **User Reviews**:
        - `rating` (float): Rating of the product (from 1.0 to 5.0).
        - `title` (str): Title of the user review.
        - `text` (str): Text body of the user review.
        - `images` (list): Images that users post after they have received the product.
        - `asin` (str): ID of the product.
        - `parent_asin` (str): Parent ID of the product. Note: Products with different colors, styles, sizes usually belong to the same parent ID. **Use parent ID to find product information**
        - `user_id` (str): ID of the reviewer.
        - `timestamp` (int): Time of the review (unix time).
        - `verified_purchase` (bool): User purchase verification.
        - `helpful_vote` (int): Helpful votes of the review.
    - **Product Metadata**:
        - `main_category` (str): Main category (i.e., domain) of the product.
        - `title` (str): Name of the product.
        - `features` (list): Bullet-point format features of the product.
        - `description` (list): Description of the product.
        - `price` (float): Price in US dollars (at time of crawling).
        - `images` (list): Images of the product.
        - `store` (str): Store name of the product.
        - `details` (dict): Product details, including materials, brand, sizes, etc.
        - `parent_asin` (str): Parent ID of the product.

* **Stream processing**: To emulate real-time data ingestion, a **Microsoft Azure Event Hub** instance was configured with a Kafka-compatible topic named `amazonreviews`. This topic continuously streams data to the Spark job `handle-streaming-data`, which processes and forwards it to subsequent pipeline stages. The streaming records contain both `review` and `metadata` information as followed:
    ```json
    {
        "rating": 4.0,
        "review_title": "It's a gift",
        "review_text": "I did give this mag as a gift so I don't know if I liked it. It is fair to say however, that she (gift receiver) did and does enjoy this mag, because she requested it again, after receiving it all last year.",
        "product_id": "B00007AXX1",
        "parent_product_id": "B00007AXX1",
        "user_id": "AGOA3YQVAEQAQUD5IUQTJK56ZTFA",
        "timestamp": "1233477707000",
        "helpful_vote": 4,
        "verified_purchase": true,
        "review_images": [],
        "category": "Magazine Subscriptions",
        "product_title": "Horse Illustrated",
        "price": null,
        "store": "Eg Media Investments Llc",
        "brand": null,
        "material": null,
        "style": null,
        "color": null,
        "manufacturer": null,
        "features": [],
        "description": [],
        "first_available": "September 16, 2006",
        "package_dimensions": "10.79 x 8.11 x 0.31 inches; 9.7 Ounces",
        "product_images": [
            "https://m.media-amazon.com/images/I/51Al7cw06-L._AC_.jpg"
        ]
    }
    ```
    In addition to Event Hub instance, to enforce **Schema Validation** for both streaming and historical data, we also configure the **Schema Registry** instance, which contains `reviewSchema` and `metadataSchema` Avro schema definitions for the Spark job `raw2delta` references.

* **Batch processing**: The batch processing pipeline handles historical data, which are large-volume raw `review` and `metadata` JSON files. These files are ingested into the Lakehouse bronze layer by using **Shortcut**. In addition to historical data, the streaming data is also processed using a **micro-batching** approach. There are multiple Spark jobs to process data:
    1. **Raw2delta:** Retrieve both the **reviewSchema and metadataSchema Avro files** from the **Schema Registry to enforce consistent schema validation across streaming and batch pipelines**. The validated JSON data from both reviews and metadata are then converted into **Delta Lake format** for downstream processing.
    2. **Merge-processing**: Enriches data by merging `review` and `metadata` by the key `parent_product_id`, which is similar to the streaming data.
    3. **Handle-historical-data**: In order to push data into **SQL Database**, it is necessary to create **primary key** for all the **SQL tables**. To do that, we generate `review_id`, `time_id`, `product_id`, `parent_product_id`, `store_id` and `brand_id` using **UUIDv7** generator. Additionally, we also convert the `timestamp` field to human readable format.
    4. **Handle-streaming-data**: Similar to the **Handle-historical-data** job but for the streaming data using **micro-batch** mechanism.
    5. **Generate-dim-fact**: Create and push the structured data into **SQL Database**, which adheres the **Dimensional fact model**. The detailed schema of data model will be described in details in following sections.
    6. **Generate-data-marts**: Create and push the data marts into **SQL Database** by using aggregation functions that are ready to be export into **Power BI**. The detailed schema of data model will be described in details in following sections.
## RAG-based Recommendation Pipeline
To enable meaningful and explainable recommendations, our approach analyzes **customer reviews** at a **feature level**, identifying specific **product attributes** mentioned by users and quantifying their sentiment toward each aspect. 

Each **product** in the Amazon Reviews dataset is associated with a predefined **category** and **features** that capture the key aspects customers typically comment on. For example, the category *Shampoo* will usually be described by features such as *Moisturizing Effect*, *Scent Pleasantness*, or *Value for Money*. For details, these categories and features are stored in a JSON file `category_to_features.json` for clarification, where every **feature** includes a **description** and a **binary sentiment score** guideline. 

For example, in the *Shampoo* category:

```json
{
    "feature_name": "Gentleness",
    "value_description": "A score of 0 represents a harsh product that causes scalp irritation, itchiness, or dandruff, while 1 represents a gentle, soothing product that improves scalp health."
}
```

The overall architecture contains two phases, which are **Offline processing** and **Online processing**.
### Offline processing
1. **Feature and Sentiment Extraction**: 

    During preprocessing, an **LLM-based feature extraction** analyzes each **review** to detect which **category** and **features** are mentioned and assigns **sentiment scores** accordingly. For example:

    ```json
    {
        "review": "It's kind of pricey but it's totally worth it. My skin feels soft and smooth and smells great. The soap lathers really well and you don't need alot .",
        "category": "Bar soap",
        "features": [
            {
                "feature_name": "Value for price",
                "sentiment_score": 1
            },
            {
                "feature_name": "Lather quality",
                "sentiment_score": 1
            },
            {
                "feature_name": "Gentleness",
                "sentiment_score": 1
            },
            {
                "feature_name": "Scent Pleasantness",
                "sentiment_score": 1
            }
        ]
    }
    ```

    These structured JSON outputs combined with `dim_reviews` table which contains **reviews information** such as *rating* or *parent_product_id* form the `reviews_score` SQL table, which then be referenced later on by **LLM-agent** in the **real-time RAG-based recommendation** layer.

    The `reviews_score` can be illustrated as below:

    <p align="center">
    <img src="assets/reviews_score_table.png" alt="Reviews score table"/>
    </p>


2. **Product-Level Feature Score**:
    
    After extracting feature-level sentiments from individual reviews, the next stage focuses on aggregating these results to build a **product–level feature score**, which is a **product score per feature**.

    A **product score per feature** represents the aggregated score sentiment derived from **all customer reviews about a specific product feature** — quantifying how positively or negatively users perceive that aspect of the product.

    Specifically, for **each product**, the system **aggregates review-level scores** to compute **average sentiment score for every feature**.

    For each product \( p \) and feature \( f \), the **average sentiment score** is calculated as:

    $$
    \text{FeatureScore}(p, f) = \frac{\sum_{i=1}^{N_{p,f}} s_i}{N_{p,f}}
    $$

    <p><b>Where:</b></p>

    <blockquote>

    <p><b>s<sub>i</sub></b> ∈ {0, 1} — Sentiment value extracted from the i-th review.</p>
    <ul>
    <li>1 → positive sentiment (satisfied user experience).</li>
    <li>0 → negative sentiment (dissatisfied user experience).</li>
    </ul>

    <p><b>N<sub>p,f</sub></b> — Total number of reviews mentioning feature <b>f</b> for product <b>p.</b></p>

    <p><b>FeatureScore(p, f)</b> ∈ [0, 1] — Aggregated sentiment score for feature <b>f</b> for product <b>p.</b></p>

    </blockquote>

    These metrics combine with `dim_parent_products` table forms the `products_score` table, which summarizes the **average feature sentiment** for each product. This table serves as the foundation for the **RAG-based product recommendation** component to retrieve **top K products** that best match the **user’s requested category** and **desired feature preferences**.

    The `products_score` table can be illustrated as below:

    <p align="center">
    <img src="assets/product_level_feature_score.png" alt="Product-level Feature score"/>
    </p>

### Online processing
While the offline processing phase focuses on transforming raw reviews into structured, interpretable data and then aggregating them into **product-level feature scores**, the **online processing phase** leverages these curated knowledge to dynamically respond to user queries. This marks the shift from **data preparation** to **intelligent recommendation**, where insights generated from historical and streaming data are now applied through **Agentic RAG reasoning**.

The online processing phase begins when a user submits a natural-language query through the chat interface, such as he/she complains about a specific category: 

*I’m not happy with my current shampoo for my child because it irritates my scalp, leaves my hair dry, and has an overpowering fragrance. Could you recommend something better?*

1. **LLM-based Router**

    After getting user query, there is a **LLM-based Router** which simply determine:

    *Do I need addtional information ?*

    - If **No**, the **Router** will route the query to the **below branch**, which is a **General LLM** and give the user general response based on the query.

    - If **Yes**, the **Router** will route the query to the **upper branch**, which is a **Recommendation LLM** to extract **user's requested category and features** as following.

2. **Category and Feature extraction**
    
    Similar to the offline processing phase, the system first employs a **LLM-based feature extraction** to interpret the query, identifying the **product category** (e.g., *shampoo*) and the **desired features** (e.g., *gentleness, moisturizing effect*). As a result, the structured JSON will be generated. For example, with the above request, the output will be:

    ```json
    {
        "category": "Shampoo",
        "features": [
            {
                "feature_name": "Gentleness",
                "sentiment_score": 1
            },
            {
                "feature_name": "Moisturizing Effect",
                "sentiment_score": 1
            },
            {
                "feature_name": "Scent Intensity",
                "sentiment_score": 0
            }
        ]
    }
    ```
    The above example output indicates that the system should retrieve **shampoos** with the **highest possible sentiment scores** for *Gentleness* and *Moisturizing Effect*, while preferring products with the **lowest possible sentiment score** for *Scent Intensity*. 

    In other words, the user is looking for shampoos that are **gentle**, **deeply moisturizing**, and have a **mild or subtle scent**.

2. **Top-K Products Retrieval and Ranking**

    2.1. **Product Filtering and Confidence-Based Prioritization**

    Before calculating the final product scores, a preprocessing step is applied to aggregate and filter products based on their **number of reviews and features**.

    First, the LLM agent identifies products that contain a **complete set of target features**, then calculates each **product’s percentage of total reviews**. After that, the agent selects the **top products** that together represent a specified portion of all reviews (e.g. **top 60%** in this project) for downstream scoring and ranking.

    <p align="center">
    <img src="assets/products_filtering.png" alt="Products Filtering"/>
    </p>

    As a result, the system focuses on the **most representative** and **well-reviewed products**, reducing noise from sparse or incomplete data before ranking and recommendation.

    2.2. **Overall Product Scoring and Top-K Selection**
    
    After filtering products, the system computes an overall product score by **average the sentiment scores across all relevant features for each product**. 

    $$
    \text{OverallScore}(p) = \frac{1}{M_p} \sum_{f=1}^{M_p} 
    \begin{cases}
    \text{Score}(p, f), & \text{if } \text{sentiment\_score}(f) = 1 \\
    1 - \text{Score}(p, f), & \text{if } \text{sentiment\_score}(f) = 0
    \end{cases}
    $$

    <p><b>Where:</b></p>

    <blockquote>

    <p><b>p</b> — Product identifier</p>
    <p><b>f</b> — Feature associated with the product</p>
    <p><b>M<sub>p</sub></b> — Total number of extracted features for product <b>p</b></p>
    <p><b>Score(p, f)</b> — Aggregated sentiment score for feature <b>f</b></p> with respect to product <b>p</b>
    <p><b>sentiment_score(f)</b> — Desired sentiment direction</p>

    </blockquote>

    This aggregated score represents the **product’s overall quality** and **user satisfaction level**, integrating multiple aspects such as *Gentleness, Moisturizing Effect, and Scent Pleasantness*.

    The resulting overall score provides a unified metric for evaluating and ranking products across all user-relevant dimensions.

    Products are then **ranked by their total scores**, and the **top-K candidates** are selected for downstream **RAG-based recommendation** and **explanation generation**.

    The **top-k products** can be illustrated as below:

    <p align="center">
    <img src="assets/top_k_products.png" alt="Top K Products"/>
    </p>

    *Note: LLM Agent can re-extracted the user's requested **category** as well as **features** and re-query the `products_score` table multiple times if needed based on the top-k products it receives to refine or expand the recommendation results.*

3. **Top-K Review Retrieval**

    After obtaining the **top-K products**, the LLM-agent uses each product’s **parent_product_id** to reference the `dim_reviews` SQL table and retrieve the **top-K most relevant reviews** that match the user’s requested **feature names** and **desired sentiment scores**.

    The retrieved reviews are then **ranked by their helpfulness** using the `helpful_vote` field to prioritize the most informative user feedback. This step ensures that the system surfaces reviews that are not only contextually aligned with the user’s query but also validated by other users as useful.

    <p align="center">
    <img src="assets/top_k_reviews.png" alt="Top K Reviews"/>
    </p>

4. **Recommendation Response Generation**

    In the final stage, the **LLM-based generation module** produces the natural-language recommendation by leveraging not only the retrieved **products** and **review summaries**, but also a rich set of supporting attributes. These include each product’s **number of reviews**, **percentage of positive reviews**, **helpful votes**, and **average rating** — all derived directly from **real customer feedback**. 
    
    By grounding its reasoning in authentic, user-generated evidence, the system provides **transparent and explainable recommendations** that reflect collective customer sentiment rather than opaque algorithmic scores. This evidence-driven approach distinguishes **Fabric Intelligence** from traditional recommendation systems, ensuring that every suggestion is supported by verifiable insights extracted from **genuine reviews**.

## Components used in the Project
- **Data Sources**: Reviews and Metadata JSON files, Streaming Simulation data, Delta Lake parquet files.
- **Microsoft Fabric**: Shortcuts, Lakehouse, Spark Notebooks, SQL Database, PowerBI.
- **Azure Components**: Event Hubs, Schema Registry, Azure OpenAI LLM.

## Detailed Project Setup
### Microsoft Fabric Infrastructures
#### Creation of Fabric Workspace and Lakehouse
1. **Create a Fabric enabled workspace in** **[app.fabric.microsoft.com](https://app.fabric.microsoft.com/home?experience=fabric-developer)**

    ![Fabric Workspace](assets/setup_fabric_workspace.png)

2. **Create a Lakehouse in Microsoft Fabric**
- We will bring the data into Lakehouse to perform insights using **Medallion Architecture**.
- Search for **Fabric Lakehouse Option** and click on **New Fabric Item** option.
![Lakehouse](assets/lakehouse.png)
- A new **Lakehouse window** opens and then provide details accordingly.
![Lakehouse details](assets/lakehouse_details.png)
- A lakehouse when created will have a **SQL analytics endpoint**. In this project, we named our Lakehouse as **amazonLakehouse**.

    <p align="center">
    <img src="assets/lakehouse_creation.png" alt="Lakehouse Creation"/>
    </p>

#### Creation of Fabric SQL Database
- We choose **SQL Database** as our **Gold layer**, which stores the structure data: `dim_fact_tables`, `datamart_tables`, `reviews_score` and `products_score`.
- Similar to the Lakehouse setup, first we search for **SQL database (preview)** and click on **New Fabric Item** option.
![SQL db](assets/sql_db.png)
- A new **SQL database window** opens and then provide details accordingly.

    <p align="center">
    <img src="assets/sql_details.png" alt="SQL details"/>
    </p>

- A SQL database when created will have a **SQL analytics endpoint**. In this project, we named our Lakehouse as **amazonDB**.

    <p align="center">
    <img src="assets/sql_creation.png" alt="SQL creation"/>
    </p>

### Streaming pipeline
1. **Setup Mircrosoft Azure Event Hubs Namespace**
- First, on the **[portal.azure.com](https://portal.azure.com/?l=en.en-us#home)**, searching for **Event Hubs** on the search bar.
![Event Hubs setup](assets/eventhubs_setup.png)
- In the **Event Hubs interface**, we click on the **Create** option on the left corner.
![Event Hubs interface](assets/event_hubs_interface.png)
- Next we need to privide **configurations** for the creation of **Event Hubs** namespace:
![Event Hubs Configurations](assets/event_hubs_configs.png)
    1. Choosing the **Subscription** and **Resource Group**.
    2. Provide the **Namespace** name, in this project, we named it as **amazonstreaming**.
    3. Choosing **Region** and **Pricing tier**. In this project, we choose the **Standard** option for trade-off between price and performance.

    After finish the configurations, click on the **Review + create** for create **Event Hubs** namespace.

- Ater create **Event Hubs** namespace successfully, we can go to the **Resource** to see the details.
![Event Hubs details](assets/event_hubs_details.png)

2. **Creation of Event Hub Instance**
- First, click on the **+ Event Hub** button on the left corner to create **Event Hub Instance**.
- Next, we need to provide details for our **Event Hub Instance**:
![Event Hubs Instance details](assets/event_hubs_instance_configs.png)
    1. Provide **Event Hub Instance name**, in this project, we named it as **amazonreviews**
    2. Choosing the **number of Partitions**, we leave this config equal to **1** as default.
    3. Setting the **Retention time**, we set it equal to **8 hours**.

    After finish the configurations, click on the **Review + create** button to create the **Event Hub Instance**

    ![Event Hubs Instance Success](assets/event_hub_instance_success.png)

3. **Creation of Schema Registry**
- First, create the **Schema Group** by clicking on the **Schema Registry** in the **Entities** block and then the **+ Schema Group**.
![Schema Group](assets/schema_registry_gr.png)
- After that, we need to provide details for **Schema Group**:
    1. Provide **Schema Group Name**, in this case, we named it as **amazonreviews**.
    2. Choose the **Serialization Type** as **Avro** type.
    
    After finish the configurations and click on the **Create** button, we can see the **Schema Group** has been created successfully.
    ![Schema Group Success](assets/schema_registry_gr_success.png)

4. **Upload Avro Schema Definitions**
- After create **Schema Group** successfully, go to the **Schema Group** resource to create **Schema** instance by clicking on the **+ Schema** button.
![Schema Instance](assets/schema_upload.png)
- Provide details for **Schema** instance:
    1. Give the **Schema** instance name which follows the format: `namespace`.`schemaName`, in this case, the name is `amazonstreaming`.`ReviewSchema`.
    2. Upload the `reviewSchema` Avro file.

    After finish the configurations and click on the **Create** buttonm, we can see the `reviewSchema` **Schema Instance** has been created successfully.
- Do exactly the same process for the `metadataSchema` and `mergeSchema`. After that, we can see all of three **Schema Instances** have been created successfully.

    <p align="center">
    <img src="assets/schema_success.png" alt="Schema Instance"/>
    </p>    

### Batch pipeline
#### Get the `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_SECRET_VALUE`
First, to get the **Avro Schema Definitions**, we first need to get the `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_SECRET_VALUE`
1. **Register an Application**
- First, on the **[portal.azure.com](https://portal.azure.com/?l=en.en-us#home)**, searching for **App registrations** on the search bar.
![App registrations search bar](assets/app_registration_search_bar.png)
- Second, click on the **+ New registration** button.
![App registrations](assets/app_registration.png)
- Third, provide **Registration name** and click on the **Register** button.
![App registrations details](assets/app_registration_details.png)

2. **Get the `AZURE_TENANT_ID` and `AZURE_CLIENT_ID`**
- After registering an application, go to the **App registrations** resource and get the `AZURE_TENANT_ID` and `AZURE_CLIENT_ID`.
![Tenant Client](assets/client_tenant_ID.png)

3. **Get the `AZURE_SECRET_VALUE`**
- Get the **`AZURE_SECRET_VALUE`** in the **Certificates & secrets** section.
![Secret Value](assets/secret_value.png)

#### Create Environment
In order to use the `azure-schemaregistry` and `azure-schemaregistry-avroencoder` we need to create **Environment** which contains **Public Libraries**
1. **Create Environment Instance**
- In the workspace, create **Environment** item.
![Environemnt creation](assets/environment_creation.png)

2. **Install Libraries**
- In the **Environment** item, navigate to the **Public Library** in the **Libraries** block and install these library:
![Environemnt details](assets/environment_details.png)

- After installing successfully, we publish the **Environment** and wait for few minutes to finish.

## Streaming Data Ingestion
### Simulate the streaming data ingestion
1. **Get the Event Hub Primary Connection String**
- In order to connect to the **Event Hub Instance**, we need to get the **Connection String**:
![Connection String](assets/eh_access_key.png)

    1. Go to the **Event Hubs Namespace**.
    2. Go to the **Shared access policies** in the **Settings** block.
    3. Clicking on the **RootManageSharedAccessKey** and get the **Primary Connection String**.

2. **Change the configurations**
- In the `streaming_producer.py` file, modify these configurations:

    <p align="center">
    <img src="assets/changing_configs.png" alt="Changing Configs"/>
    </p>

    1. `event_hub_namespace`: **Event Hub Namespace**
    2. `connection_string`: **Primary Connection String**

3. **Download raw JSON data**
- Before pushing streaming data into **Event Hub Instance**, we need to download raw JSON files for **reviews** and **product metadata** from [**this link**](https://drive.google.com/drive/folders/1UdMrdF8jPW-BVy_DTMP3FqqFfHDzIaSF?usp=drive_link) and put them into `data/processed` folder.

4. **Runing Python File**
- After changing the configurations in the `configs.py` file, we can push the streaming data into the **Event Hub Instance** simply by running:

    ```bash
    pip install -r requirements.txt
    python streaming_producer.py
- We can check the streaming records in the **Data Explorer** and click on the **View events** button.
![Streaming](assets/streaming_records.png)

## Batch Processing
1. **Create Spark Notebooks and change Environment**
- First, to handle the streaming and historical data, we need to create two **Spark Notebooks**, which are named `data_processing` and `handle_streaming_data`
- Change the **Environment** to the one that created above.

    <p align="center">
    <img src="assets/changing_environment.png" alt="Changing Env"/>
    </p>

2. **Push raw JSON files**
- In the **Lakehouse**, create folder `Files/bronze/reviews/` and `Files/bronze/metadata/`, which can be considered as our **Bronze Layer**.
- Inside the `Files/bronze/reviews/` folder, push the raw JSON file `All_Beauty.jsonl` which contains raw **reviews**.
![Bronze Reviews](assets/bronze_reviews.png)

- Inside the `Files/bronze/metadata/` folder, push the raw JSON file `meta_All_Beauty.jsonl` which contains raw **metadata** for products.
![Bronze Metadata](assets/bronze_metadata.png)

3. **Role Assignments**
- In order to **read and list the Avro Schema definitions**, we need to assign the role for the application:

    1. In the **Event Hubs Namespace**, click on the **Access control (IAM)** section.
    2. Choose the **Schema Registry Reader** and assign for the **Application** which is registered above. This gives the **Application** **permissions to read and list the Avro Schema definitions**.

    ![Schema Registry Reader](assets/grand_access_schema.png)

4. **Changing Evironment Variables**
- In the `data_processing` notebook file, changing these **Environment variables**:

    1. `FABRIC_WORKSPACE`: Name of **Fabric Workspace**.
    2. `LAKEHOUSE_ID`: Name of **Lakehouse**.
    3. `GROUP_NAME`: **Schema Group Name**.
    4. `EVENT_HUBS_NAMESPACE`: **Event Hubs namespace**.
    5. `AZURE_TENANT_ID`: **AZURE_TENANT_ID**.
    6. `AZURE_CLIENT_ID`: **AZURE_CLIENT_ID**.
    7. `AZURE_SECRET_VALUE`: **AZURE_SECRET_VALUE**.

- Get the `review` and `metadata` **Schema ID** and change these **Environment variables**:

    <p align="center">
    <img src="assets/schema_ids.png" alt="Schema ID"/>
    </p>

    1. `REVIEW_SCHEMA_ID`: **ID of Review Schema instance**.
    2. `METADATA_SCHEMA_ID`: **ID of Metadata Schema instance**.

    <p align="center">
    <img src="assets/changing_env_1.png" alt="Changing Env 1"/>
    </p>

5. **Get Fabric SQL Database configurations**
- Get the **SQL Server** and **SQL database** in the **SQL Database** instance:

    <p align="center">
    <img src="assets/sql_connection_string.png" alt="sql configs"/>
    </p>

- Changing these **Environment variables**:

    <p align="center">
    <img src="assets/sql_envs.png" alt="sql Envs"/>
    </p>

    1. `SQL_SERVER`: **SQL Server**.
    2. `SQL_DATABASE`: **SQL Database**.
    1. `USERNAME`: **Username of Microsoft Azure**.
    2. `PASSWORD`: **Password of Microsoft Azure**.

2. **Execution steps**
- After handling **Environments variables**, we can execute the each code block in the `data_processing` notebook file. It will handle all the logics as discussed in the **Data Processing Pipeline** section for **historical data**.
- All the processed data follows the **Delta Lake Format** and will be pushed to the **Silver Layer** on the **Lakehouse**.

    <p align="center">
    <img src="assets/batch_processing_success.png" alt="Silver Layer Success"/>
    </p>

- The `dim_fact` and `datamart` tables are pushed to the **Fabric SQL Database**, which is our **Gold Layer**.

    <p align="center">
    <img src="assets/gold_layer.png" alt="Gold Layer"/>
    </p>

## Stream Processing
- Similar to **Batch Processing** setup, we also need to change the **Environment Variables**:
![Streaming Envs](assets/streaming_env_vars.png)

    - `MERGE_SCHEMA_ID`: **ID of Merge Schema instance**.

- In this streaming pipeline, the Spark job will get the **micro-batch data** for every **60 seconds**, process the data and push them into the **Silver Layer** on the **Lakehouse** in the folder:

    <p align="center">
    <img src="assets/streaming_success.png" alt="Streaming Success"/>
    </p>

    `Files/silver/streaming-data/YYYY-MM-DD` for the day they have been processed, so we can update the **Gold Layer** by the end of the day without duplication.

## Data Presentation
### Semantic Model
A Semantic Model is used to build a business layer with standardised metrics and relationships, establishing a single source of truth for reporting and querying. In this case it is used as the underlying model for the PowerBI report.

#### Creation of Semantic Model
- From your **Fabric Workspace**, search and click on **Semantic Model** to create new Semantic model.
- Provide name for semantic model.
- Select the **Tables in the SQL Database** you want to bring into your model and click on **Confirm**.

    <p align="center">
    <img src="assets/dim_fact_creation.png" alt="Create dim fact"/>
    </p>

- The **Schema** and **Relationships** for `dim_fact` and `datamart` tables are shown below.

#### Dim-fact tables
- Dim Fact tables schema.

    <p align="center">
    <img src="assets/dim_fact_schema.png" alt="Dim Fact schema"/>
    </p>

- Dim Fact tables relationships.

    <p align="center">
    <img src="assets/dim_fact_relationship.png" alt="Dim Fact relationship"/>
    </p>

#### Datamarts
- Datamart tables schema, which contains **Numerical values** aggregated over `product_id`, `parent_product_id`, `user_id`, `category`, `brand_id` and `store_id`.

    <p align="center">
    <img src="assets/data_mart_schema.png" alt="Datamarts schema"/>
    </p>

### PowerBI Report
The final product of this project is a **PowerBI report** that presents the **Copilot insights**, **underlying trend and data** in a clear and concise manner. The main components of the report include:

- Comparisons between **brands performance**, including: **Revenue by Year**, **Average Rating by Year** and **Sell Products by Year**.

    ![PowerBI page 1](assets/powerBI_page1.png)

- Deep analysis of specific brand, including: **Ratings Distribution over Years**, **Revenue Percentage by Product ID** and **Ratings Percentage by Brand**. From these indicators, we can infer the **overall quality of the specific product over years** through **ratings** and **other meaningful attributes**.

    ![PowerBI page 2](assets/powerBI_page2.png)

## Agentic RAG-based Product Recommendation
### Offline Processing
Due to the offline processing steps are extremely heavy, we've already exported the `reviews_score` and `products_score` SQL tables to `reviews_score.jsonl` and `products_score.jsonl` files for the ease of reproducing. Therefore, we just need to run the `llm_db_processing` notebook to push these files into **SQL Database server**.

### Online Processing
The **RAG-based Product Recommendation** system is deployed on our local machine using **Streamlit** and connect to the **Fabric SQL Database** in our **Gold layer**.

- First, we need to install **ODBC Driver 18 for SQL Server** in our local machine:
    ```bash
    bash sql_connection/install.sh
    ```

- Next, in order to run the recommendation system, we need to change the configurations to connect with our **Fabric SQL Database**:
    <p align="center">
    <img src="assets/recsys_sql_configs.png" alt="Recsys sql connection"/>
    </p>

- After installing and modifying configurations successfully, we can run the system by:
    ```bash
    cd LLM/
    bash run_recommendation.sh
    ```

- The program will open port `2001` in your local machine, and we can access on browser through `localhost:2001`.

    <p align="center">
    <img src="assets/recsys_interface.png" alt="Recsys interface"/>
    </p>

- We now can query the product simply by giving the system **product category** and **features** we concern about:

    <p align="center">
    <img src="assets/recsys_interface_2.png" alt="Recsys interface 2"/>
    </p>

- For example:

    *My current conditioner makes my hair rough, dull, and leaves my scalp greasy — it’s really frustrating. Can you recommend something better?*

    The recommendation system automatically extract **user's requested category and features** and suggest products based on them
   
    <p align="center">
    <img src="assets/recsys_interface_3.png" alt="Recsys interface 3"/>
    </p>

    We can get also get more **products details and relevant user feedback**:

    <p align="center">
    <img src="assets/recsys_interface_4.png" alt="Recsys interface 4"/>
    </p>

    <p align="center">
    <img src="assets/recsys_interface_5.png" alt="Recsys interface 5"/>
    </p>

    As we can see, the system give us the **product details** and **user feedback**, which strongly related to our requested **features** (*lightweight conditioner, doesn't leave hair greasy, leave my hair soft*) and can be considered as evidence for the recommendation choices.