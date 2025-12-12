from port_ocean.utils import http_async_client

class HarborHandler:
  def __init__(self, token: str):
    self.token = token
    self.client = http_async_client


    async def get_projects(self):
      url= "https://localhost:8081/api/v2.0/projects"
      headers = {"Authorization": f"Bearer {self.token}"}
      return await self.client.get(url, headers=headers)
