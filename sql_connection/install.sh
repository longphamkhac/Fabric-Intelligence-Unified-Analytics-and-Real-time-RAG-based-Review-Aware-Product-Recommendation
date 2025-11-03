# 1️⃣ Add Microsoft’s GPG key
curl https://packages.microsoft.com/keys/microsoft.asc | \
    sudo gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg

# 2️⃣ Add the Ubuntu 22.04 repo (works on 24.04 too)
curl https://packages.microsoft.com/config/ubuntu/22.04/prod.list | \
    sudo tee /etc/apt/sources.list.d/mssql-release.list

# 3️⃣ Update packages
sudo apt-get update

# 4️⃣ Install ODBC Driver 18
sudo ACCEPT_EULA=Y apt-get install -y msodbcsql18