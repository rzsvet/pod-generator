from fastapi import FastAPI, HTTPException, status
from kubernetes import client, config
from kubernetes.client.rest import ApiException
from datetime import datetime, timedelta
from typing import List, Dict, Optional
from pydantic import BaseModel
import asyncio
import logging
import os

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Pod Generator Service",
    description="Сервис для создания и управления подами в Kubernetes",
    version="1.0.0"
)

# Получение namespace из переменной окружения
NAMESPACE = os.getenv("KUBERNETES_NAMESPACE", "default")
logger.info(f"Используется namespace: {NAMESPACE}")

# Модели Pydantic
class PodCreateRequest(BaseModel):
    image: str
    name: Optional[str] = None

class PodInfo(BaseModel):
    name: str
    status: str
    created: str
    image: str
    node: Optional[str] = None

class HealthCheck(BaseModel):
    status: str
    timestamp: str
    pods_tracked: int
    namespace: str

# Загрузка конфигурации Kubernetes
def setup_kubernetes():
    try:
        # Пытаемся загрузить in-cluster конфиг
        config.load_incluster_config()
        logger.info("Загружена in-cluster конфигурация Kubernetes")
    except config.ConfigException:
        try:
            # Для локальной разработки
            config.load_kube_config()
            logger.info("Загружена локальная kube-config конфигурация")
        except config.ConfigException as e:
            logger.error(f"Не удалось загрузить конфигурацию Kubernetes: {e}")
            raise

setup_kubernetes()

# Инициализация клиентов Kubernetes
v1 = client.CoreV1Api()
batch_v1 = client.BatchV1Api()

# Словарь для отслеживания времени создания подов
pod_timestamps: Dict[str, datetime] = {}

async def create_pod(image_name: str, pod_name: str) -> bool:
    """Асинхронное создание пода с указанным образом"""
    
    # Конфигурация контейнера
    container = client.V1Container(
        name=pod_name,
        image=image_name,
        image_pull_policy="IfNotPresent",
        resources=client.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "128Mi"},
            limits={"cpu": "500m", "memory": "512Mi"}
        )
    )
    
    # Спецификация пода
    pod_spec = client.V1PodSpec(
        containers=[container],
        restart_policy="Never"
    )
    
    # Метаданные пода
    metadata = client.V1ObjectMeta(
        name=pod_name,
        namespace=NAMESPACE,
        labels={
            "app": "generated-pod", 
            "managed-by": "pod-generator-service",
            "generated-at": datetime.now().strftime("%Y%m%d-%H%M%S")
        }
    )
    
    # Тело пода
    pod_body = client.V1Pod(
        api_version="v1",
        kind="Pod",
        metadata=metadata,
        spec=pod_spec
    )
    
    try:
        # Создание пода (синхронный вызов в thread pool)
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            None, 
            lambda: v1.create_namespaced_pod(namespace=NAMESPACE, body=pod_body)
        )
        logger.info(f"Под {pod_name} с образом {image_name} создан в namespace {NAMESPACE}")
        return True
    except ApiException as e:
        logger.error(f"Ошибка при создании пода {pod_name} в namespace {NAMESPACE}: {e}")
        return False

async def delete_pod(pod_name: str) -> bool:
    """Асинхронное удаление пода"""
    try:
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            None,
            lambda: v1.delete_namespaced_pod(
                name=pod_name,
                namespace=NAMESPACE,
                body=client.V1DeleteOptions(
                    propagation_policy='Foreground',
                    grace_period_seconds=30
                )
            )
        )
        logger.info(f"Под {pod_name} удалён из namespace {NAMESPACE}")
        return True
    except ApiException as e:
        if e.status == 404:
            logger.info(f"Под {pod_name} уже удалён из namespace {NAMESPACE}")
            return True
        else:
            logger.error(f"Ошибка при удалении пода {pod_name} из namespace {NAMESPACE}: {e}")
            return False

async def clean_old_pods():
    """Асинхронная очистка старых подов"""
    while True:
        try:
            current_time = datetime.now()
            pods_to_delete = []
            
            # Создаем копию для безопасной итерации
            pods_copy = pod_timestamps.copy()
            
            for pod_name, creation_time in pods_copy.items():
                if current_time - creation_time > timedelta(minutes=30):
                    pods_to_delete.append(pod_name)
            
            for pod_name in pods_to_delete:
                success = await delete_pod(pod_name)
                if success:
                    pod_timestamps.pop(pod_name, None)
            
            await asyncio.sleep(60)  # Проверка каждую минуту
            
        except Exception as e:
            logger.error(f"Ошибка в очистке подов: {e}")
            await asyncio.sleep(300)  # Пауза при ошибке

@app.on_event("startup")
async def startup_event():
    """Запуск фоновых задач при старте приложения"""
    asyncio.create_task(clean_old_pods())
    logger.info(f"Сервис запущен в namespace {NAMESPACE}, фоновая очистка подов активна")

@app.post("/pod/generate", response_model=dict, status_code=status.HTTP_201_CREATED)
async def generate_pod(request: PodCreateRequest):
    """Создание нового пода с указанным образом"""
    
    # Валидация имени образа
    if not request.image or ':' not in request.image:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Неверный формат имени образа. Используйте format: name:tag"
        )
    
    # Генерируем имя пода
    if request.name:
        pod_name = request.name
        # Проверяем, существует ли уже под с таким именем
        try:
            loop = asyncio.get_event_loop()
            existing_pod = await loop.run_in_executor(
                None,
                lambda: v1.read_namespaced_pod(name=pod_name, namespace=NAMESPACE)
            )
            if existing_pod:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Под с именем {pod_name} уже существует в namespace {NAMESPACE}"
                )
        except ApiException as e:
            if e.status != 404:  # Если ошибка не "не найдено", то что-то другое
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail=f"Ошибка при проверке существования пода: {e}"
                )
    else:
        timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        pod_name = f"generated-pod-{timestamp}"
    
    # Создаем под
    success = await create_pod(request.image, pod_name)
    
    if not success:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Не удалось создать под в namespace {NAMESPACE}"
        )
    
    # Запоминаем время создания
    pod_timestamps[pod_name] = datetime.now()
    
    return {
        "message": "Под успешно создан",
        "pod_name": pod_name,
        "image": request.image,
        "namespace": NAMESPACE,
        "created_at": datetime.now().isoformat()
    }

@app.get("/pods", response_model=List[PodInfo])
async def list_pods():
    """Получение списка всех созданных подов"""
    try:
        loop = asyncio.get_event_loop()
        pods = await loop.run_in_executor(
            None,
            lambda: v1.list_namespaced_pod(
                namespace=NAMESPACE,
                label_selector="managed-by=pod-generator-service"
            )
        )
        
        pod_list = []
        for pod in pods.items:
            pod_list.append(PodInfo(
                name=pod.metadata.name,
                status=pod.status.phase or "Unknown",
                created=pod.metadata.creation_timestamp.isoformat() if pod.metadata.creation_timestamp else "unknown",
                image=pod.spec.containers[0].image if pod.spec.containers else "unknown",
                node=pod.spec.node_name
            ))
        
        return pod_list
    
    except ApiException as e:
        logger.error(f"Ошибка при получении списка подов из namespace {NAMESPACE}: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Не удалось получить список подов из namespace {NAMESPACE}"
        )

@app.delete("/pod/{pod_name}", status_code=status.HTTP_200_OK)
async def delete_pod_endpoint(pod_name: str):
    """Удаление конкретного пода"""
    success = await delete_pod(pod_name)
    
    if success:
        pod_timestamps.pop(pod_name, None)
        return {"message": f"Под {pod_name} удалён из namespace {NAMESPACE}"}
    else:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Не удалось удалить под {pod_name} из namespace {NAMESPACE}"
        )

@app.get("/health", response_model=HealthCheck)
async def health_check():
    """Проверка здоровья сервиса"""
    return HealthCheck(
        status="healthy",
        timestamp=datetime.now().isoformat(),
        pods_tracked=len(pod_timestamps),
        namespace=NAMESPACE
    )

@app.get("/")
async def root():
    """Корневой endpoint"""
    return {
        "message": "Pod Generator Service",
        "version": "1.0.0",
        "namespace": NAMESPACE,
        "endpoints": {
            "create_pod": "POST /pod/generate",
            "list_pods": "GET /pods",
            "delete_pod": "DELETE /pod/{name}",
            "health": "GET /health"
        }
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8080,
        reload=False,
        log_level="info"
    )