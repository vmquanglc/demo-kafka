using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;

namespace KafkaDemoApi.Controllers
{
    [ApiController]
    [Route("[controller]")]
    public class KafkaController : ControllerBase
    {
        private readonly KafkaProducerService _producer;

        public KafkaController(KafkaProducerService producer)
        {
            _producer = producer;
        }

        [HttpPost("publish")]
        public async Task<IActionResult> Publish([FromBody] object payload)
        {
            try
            {
                string message = payload?.ToString();
                var res = await _producer.PublishAsync("topic-test",Guid.NewGuid().ToString(), message);
                return Ok(res);
            }
            catch (Exception ex)
            {
                return Problem(ex?.Message);
            }
        }
    }
}
