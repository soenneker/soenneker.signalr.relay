using System;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Tasks;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace Soenneker.SignalR.Relay.Tests;

public sealed class RelayTokenLifetimeTests
{
    [Test]
    [Arguments(2, 60, HttpStatusCode.OK)]
    [Arguments(30, 60, HttpStatusCode.Unauthorized)]
    [Arguments(-60, -30, HttpStatusCode.Unauthorized)]
    public async Task Server_negotiation_enforces_token_lifetime_with_small_clock_skew(int validFromSeconds, int expirySeconds, HttpStatusCode expected)
    {
        const string origin = "http://127.0.0.1";
        string key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(48));
        await using var relay = RelayApplication.Build([$"--Relay:Endpoint={origin}", $"--Relay:AccessKey={key}", $"--urls={origin}:0"]);
        await relay.StartAsync();
        try
        {
            using var http = new HttpClient { BaseAddress = new Uri(relay.Urls.Single()) };
            DateTime now = DateTime.UtcNow;
            string token = new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
            {
                Issuer = "azure-signalr",
                Audience = origin + "/server/?hub=routinghub",
                NotBefore = now.AddSeconds(validFromSeconds),
                Expires = now.AddSeconds(expirySeconds),
                SigningCredentials = new SigningCredentials(new SymmetricSecurityKey(Encoding.UTF8.GetBytes(key)), SecurityAlgorithms.HmacSha256)
            });
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            using var response = await http.PostAsync("/server/negotiate?hub=routinghub", null);
            await Assert.That(response.StatusCode).IsEqualTo(expected);
        }
        finally
        {
            await relay.StopAsync();
        }
    }
}
