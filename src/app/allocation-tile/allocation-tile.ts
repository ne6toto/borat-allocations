import { Component, input, ChangeDetectionStrategy } from '@angular/core';
import { RouterLink, RouterOutlet } from '@angular/router';
import { Allocation } from '../allocation';

@Component({
  selector: 'app-allocation-tile',
  imports: [ RouterLink, RouterOutlet ],
  templateUrl: './allocation-tile.html',
  changeDetection: ChangeDetectionStrategy.Eager,
  styleUrl: './allocation-tile.scss'
})
export class AllocationTile {

  allocation = input.required<Allocation>();
} 
