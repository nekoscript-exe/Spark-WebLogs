# Análisis de resultados del servidor web

Aquí explico con mis palabras lo que salió al analizar el log del servidor con Spark. Todos los números los saqué del README del proyecto.

Para empezar, el archivo tenía 4,477,843 líneas. De esas, 4,477,811 se pudieron leer bien y solo 32 se descartaron porque no tenían el formato correcto. O sea casi todo el archivo sirvió.

## Errores HTTP

Cada vez que alguien pide algo al servidor, este responde con un código. Los que empiezan con 4 (4xx) son errores del lado del cliente, o sea que la petición venía mal o pedía algo que no existe. Los que empiezan con 5 (5xx) son errores del servidor, es decir que el servidor falló aunque la petición estuviera bien.

Un 404 significa "no encontrado": alguien pidió una página o archivo que no existe en el servidor.

En total hubo 85,002 errores 4xx y solo 5 errores 5xx. Eso me dice que el servidor casi nunca se cayó o falló por su cuenta, la mayoría de los problemas fueron peticiones a cosas que no estaban.

La ruta con más errores fue `/robots.txt`, con 51,975 respuestas 404 (como el 61% de todos los errores). No sabemos la causa exacta, pero se me ocurren algunas hipótesis:

- Puede que el sitio simplemente no tenga ese archivo creado.
- Los bots de buscadores (como Google) siempre piden `/robots.txt` para ver qué pueden revisar, entonces si no existe, cada bot genera un 404.
- También pudo existir antes y luego lo quitaron o lo movieron.

## IPs señaladas

Había 333,919 IPs distintas y se señalaron 62. Una IP se marca cuando hizo más de 100 peticiones y más del 50% de ellas terminaron en error.

Pero que una IP esté señalada no quiere decir que sea un ataque. Puede ser un bot de buscador que pide muchas veces `/robots.txt`, una red de escuela u oficina donde muchas personas salen con la misma IP, o un programa mal configurado que pide una ruta vieja una y otra vez. Para decir que es un ataque habría que revisar más cosas, como qué rutas pide y a qué horas. Por eso lo veo más como una señal para revisar y no como prueba de algo malo.

## Tráfico por hora

La hora con más peticiones fue a las 08:00, con 327,729. La de menos fue a las 22:00, con 81,183. O sea en la mañana hay como cuatro veces más tráfico que en la noche.

Yo vigilaría sobre todo la mañana, más o menos de 07:00 a 10:00, porque es cuando más gente entra y si algo falla ahí afecta a más usuarios. También le echaría un ojo a la noche, porque como hay poco tráfico normal, sería más fácil notar si una sola IP empieza a mandar muchas peticiones raras.

## Recomendaciones

Si yo fuera el administrador haría esto:

1. **Crear un archivo `/robots.txt`**, aunque sea uno sencillo. Con eso se quitarían la mayoría de los 404 y los logs quedarían más limpios para ver los errores que sí importan.
2. **Poner una alerta para las IPs señaladas**, que avise cuando una IP pase de 100 peticiones con más de la mitad en error. Así alguien la revisa a mano antes de bloquearla, para no bloquear a un buscador o a una escuela por error.
