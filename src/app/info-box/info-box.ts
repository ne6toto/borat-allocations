import { Component } from '@angular/core';
import { RouterLink } from '@angular/router';
import { MatButton } from '@angular/material/button';

@Component({
  imports: [RouterLink, MatButton],
  selector: 'app-info-box',
  styleUrl: './info-box.scss',
  templateUrl: './info-box.html',
})
export class InfoBox {
}
