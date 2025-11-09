using System.Threading.Channels;
using Microsoft.AspNetCore.Http.HttpResults;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
// Learn more about configuring Swagger/OpenAPI at https://aka.ms/aspnetcore/swashbuckle
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddHostedService<MessageSink<string>>();
builder.Services.AddSingleton<IMessageSink<string>>(sp =>
{
    return (sp
            .GetRequiredService<IEnumerable<IHostedService>>()
            .FirstOrDefault(hs => hs is MessageSink<string>) 
        as MessageSink<string>)!;
});


var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();

app.MapGet("/weatherforecast", (sp) =>
{
    var sink = sp.RequestServices.GetRequiredService<IMessageSink<string>>();
    for (int i = 0; i < 25; i++)
    {
        sink.Send($"Message {i}");
    }

    return Task.CompletedTask;
});

app.Run();

public interface IMessageSink<T>
{
    public ValueTask Send(T msg);
}

public class MessageSink<T> : BackgroundService, IMessageSink<T>
{
    private readonly Channel<T> _channel = Channel.CreateUnbounded<T>();

    public ValueTask Send(T msg) => _channel.Writer.WriteAsync(msg);
    
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await DrainAsync();
                await Task.Delay(TimeSpan.FromSeconds(3), stoppingToken);
                await _channel.Reader.WaitToReadAsync(stoppingToken);
            }
            catch (OperationCanceledException)
            {
                //in case there is some messages leftover in the sink
                //drain the sink before the application exits if something happens
                await DrainAsync();
            }
            catch (Exception)
            {
                //continue looping if a generic exception occurs
            }
        }
    }

    private const int BufferSize = 10;
    private readonly List<T> _buffer = [];
    
    private async Task DrainAsync()
    {
        do
        {
            _buffer.Clear();
            while (_channel.Reader.TryRead(out var msg) && _buffer.Count < BufferSize)
            {
                _buffer.Add(msg);
            }

            if (_buffer.Count == 0)
            {
                return;
            }

            Console.WriteLine($"Item: {_buffer.Last()}  has been performed!");
        } while (_buffer.Count == BufferSize);
    }
}